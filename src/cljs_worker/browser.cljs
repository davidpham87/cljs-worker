(ns cljs-worker.browser
  "Thin browser Web Worker shell: URL/Blob lifecycle, two-part transferable
   wire framing, codecs, rAF stream coalescing, and per-instance handles."
  (:require [cljs-worker.protocol :as proto]))

;; ---------------------------------------------------------------------------
;; Asset URL & Blob URL helpers
;; ---------------------------------------------------------------------------

(defn resolve-asset-url
  "Resolves a relative asset path against document.baseURI when available."
  [rel-path]
  (if (and (exists? js/document)
           (not-empty (.-baseURI js/document))
           (exists? js/URL))
    (.-href (js/URL. rel-path (.-baseURI js/document)))
    rel-path))

(defn create-blob-url!
  "Creates a JavaScript Blob URL from source code string."
  [code]
  (let [blob (js/Blob. #js [code] #js {:type "application/javascript"})]
    (js/URL.createObjectURL blob)))

(defn revoke-blob-url!
  "Safely revokes a Blob URL if present."
  [url]
  (when (and url (exists? js/URL) (fn? (.-revokeObjectURL js/URL)))
    (try
      (.revokeObjectURL js/URL url)
      (catch :default _ nil))))

;; ---------------------------------------------------------------------------
;; Codecs & shallow JS envelope adapter
;; ---------------------------------------------------------------------------

(def structured-clone-codec
  "Default zero-overhead codec preserving JS typed arrays and CLJS values."
  {:encode identity
   :decode identity})

(def js-object-codec
  "Recursive clj->js / js->clj codec for small plain JS worker messages."
  {:encode clj->js
   :decode #(js->clj % :keywordize-keys true)})

(defn make-shallow-js-codec
  "Builds a zero-deep-copy codec translating only envelope headers via
   :to-wire (msg -> js-obj) and :from-wire (raw-js -> envelope map)."
  [{:keys [to-wire from-wire]}]
  {:encode to-wire
   :decode from-wire})

;; ---------------------------------------------------------------------------
;; Two-part zero-copy transferable wire framing
;; ---------------------------------------------------------------------------

(defn- transfer->js-array
  [transfer]
  (when (seq transfer)
    (if (js/Array.isArray transfer)
      transfer
      (into-array transfer))))

(defn encode-frame
  "Encodes msg into #js {:data encoded :transfer js-arr-or-nil}.

   When :msg/binary and :msg/transfer are present, moves the binary payload
   out of the encoded header into a two-part tuple so Transit/EDN codecs can
   carry zero-copy ArrayBuffer Transferables."
  [{:keys [encode]} msg]
  (let [transfer (transfer->js-array (:msg/transfer msg))]
    (if (and transfer (contains? msg :msg/binary))
      (let [header (dissoc msg :msg/transfer :msg/binary)
            frame  #js [proto/transfer-frame-tag
                        (encode header)
                        (:msg/binary msg)]]
        #js {:data frame :transfer transfer})
      (let [clean (if transfer (dissoc msg :msg/transfer) msg)]
        #js {:data (encode clean) :transfer transfer}))))

(defn- transfer-frame?
  [raw]
  (and (js/Array.isArray raw)
       (identical? (.-length raw) 3)
       (identical? (aget raw 0) proto/transfer-frame-tag)))

(defn decode-frame
  "Decodes a standard or two-part transferable frame via codec."
  [{:keys [decode]} raw]
  (if (transfer-frame? raw)
    (let [header (decode (aget raw 1))]
      (if (map? header)
        (assoc header :msg/binary (aget raw 2))
        header))
    (decode raw)))

(defn post-frame!
  "Posts an encoded frame to a Worker or DedicatedWorkerGlobalScope."
  [^js target codec msg]
  (let [frame    (encode-frame codec msg)
        data     (.-data frame)
        transfer (.-transfer frame)]
    (if transfer
      (.postMessage target data transfer)
      (.postMessage target data))))

;; ---------------------------------------------------------------------------
;; Frame-coalescing stream pump (zero core.async, O(1) JS array buffer)
;; ---------------------------------------------------------------------------

(defn- schedule-flush!
  [mode flush-ms cb]
  (if (and (identical? mode :raf)
           (exists? js/requestAnimationFrame))
    {:type :raf
     :id   (js/requestAnimationFrame cb)}
    {:type :timeout
     :id   (js/setTimeout cb (if (identical? mode :raf) 16 (or flush-ms 16)))}))

(defn- cancel-scheduled!
  [{:keys [type id]}]
  (if (and (identical? type :raf)
           (exists? js/cancelAnimationFrame))
    (js/cancelAnimationFrame id)
    (js/clearTimeout id)))

(defn- extract-chunk
  [msg]
  (or (get-in msg [:msg/payload :text])
      (:msg/payload msg)))

(defn- flush-value
  [strategy ^js buf]
  (case strategy
    :concat (.join buf "")
    :latest (aget buf (dec (.-length buf)))
    (vec (array-seq buf))))

(defn- make-flush-fn
  [^js buf timer strategy on-flush]
  (fn []
    (when-let [t @timer]
      (vreset! timer nil)
      (cancel-scheduled! t))
    (when (pos? (.-length buf))
      (let [v (flush-value strategy buf)]
        (set! (.-length buf) 0)
        (on-flush v)))))

(defn- cancel-pump-timer!
  [timer]
  (when-let [t @timer]
    (vreset! timer nil)
    (cancel-scheduled! t)))

(defn create-stream-pump
  "Coalesces stream frames (:mode :raf|:ms, :strategy :concat|:batch|:latest)."
  [{:keys [mode flush-ms strategy on-flush]
    :or   {mode :raf flush-ms 16 strategy :batch}}]
  (let [buf    #js []
        timer  (volatile! nil)
        flush! (make-flush-fn buf timer strategy on-flush)]
    {:push!    (fn [item]
                 (.push buf item)
                 (when-not @timer
                   (vreset! timer (schedule-flush! mode flush-ms flush!))))
     :flush!   flush!
     :cancel!  (fn [] (cancel-pump-timer! timer) (set! (.-length buf) 0))
     :pending? (fn [] (pos? (.-length buf)))}))

;; ---------------------------------------------------------------------------
;; Per-instance Worker spawn & effect interpreter
;; ---------------------------------------------------------------------------

(defn- instantiate-source
  [{:worker/keys [source module? name]}]
  (let [opts (cond-> {}
               module? (assoc "type" "module")
               name    (assoc "name" name))
        js-opts (when (seq opts) (clj->js opts))
        stype   (:source/type source)]
    (case stype
      :factory {:instance ((:source/fn source) opts) :blob-url nil}
      :blob    (let [u (create-blob-url! (:source/code source))
                     w (if js-opts (js/Worker. u js-opts) (js/Worker. u))]
                 {:instance w :blob-url u})
      (let [u (resolve-asset-url (:source/url source))
            w (if js-opts (js/Worker. u js-opts) (js/Worker. u))]
        {:instance w :blob-url nil}))))

(defn- clear-timer!
  [timers req-id]
  (when-let [tid (get @timers req-id)]
    (swap! timers dissoc req-id)
    (js/clearTimeout tid)))

(defn- clear-all-timers!
  [timers]
  (doseq [[_ tid] @timers]
    (js/clearTimeout tid))
  (reset! timers {}))

(defn- flush-pump!
  [pumps req-id]
  (when-let [pump (get @pumps req-id)]
    (swap! pumps dissoc req-id)
    ((:flush! pump))))

(defn- cancel-pump!
  [pumps req-id]
  (when-let [pump (get @pumps req-id)]
    (swap! pumps dissoc req-id)
    ((:cancel! pump))))

(defn- deliver-terminal!
  [msg {:keys [on-success on-error on-done]}]
  (when on-done (on-done msg))
  (if (identical? (:msg/kind msg) :error)
    (when on-error (on-error msg))
    (when on-success (on-success msg))))

(defn- make-stream-handler
  [req-id {:keys [on-stream coalesce]} pumps]
  (when on-stream
    (if coalesce
      (let [pump (create-stream-pump
                  (assoc coalesce :on-flush
                         (fn [batched]
                           (on-stream {:msg/reply-to req-id
                                       :msg/kind     :stream
                                       :msg/payload  batched}))))]
        (swap! pumps assoc req-id pump)
        pump)
      nil)))

(defn- run-effect!
  [ctx [fx-kind a b c]]
  (let [{:keys [instance codec timers pumps on-event
                on-timeout on-terminate]} ctx]
    (case fx-kind
      :fx/post             (post-frame! instance codec a)
      :fx/schedule-timeout (let [tid (js/setTimeout #(on-timeout a) b)]
                             (swap! timers assoc a tid))
      :fx/cancel-timeout   (clear-timer! timers a)
      :fx/stream           (if-let [pump (get @pumps a)]
                             ((:push! pump) (extract-chunk b))
                             (when-let [f (:on-stream c)] (f b)))
      :fx/settle           (do
                             (flush-pump! pumps a)
                             (deliver-terminal! b c))
      :fx/emit-event       (when on-event (on-event a))
      :fx/revoke-blob      (revoke-blob-url! a)
      :fx/terminate        (on-terminate)
      nil)))

(defn- apply-transition!
  [{:keys [state-atom on-status] :as ctx} transition-fn]
  (let [prev-status (:worker/status @state-atom)
        {:keys [state effects]} (transition-fn @state-atom)
        next-status (:worker/status state)]
    (reset! state-atom state)
    (when (and on-status (not= prev-status next-status))
      (on-status next-status (:worker/error state)))
    (doseq [fx effects]
      (run-effect! ctx fx))))

(defn- handle-raw-message!
  [codec apply! ^js e]
  (let [decoded (try
                  {:ok true :msg (decode-frame codec (.-data e))}
                  (catch :default err
                    {:ok false :err err}))]
    (if (:ok decoded)
      (apply! #(proto/receive-msg % (:msg decoded)))
      (let [err (:err decoded)
            msg (or (and err (.-message err)) (str err))]
        (apply! #(proto/receive-decode-error % msg))))))

(defn- attach-listeners!
  [^js instance codec apply!]
  (let [on-msg #(handle-raw-message! codec apply! %)
        on-err (fn [^js e]
                 (let [text (or (and e (.-message e)) (str e) "Worker error")]
                   (apply! #(proto/fail-worker % text))))]
    (.addEventListener instance "message" on-msg)
    (.addEventListener instance "error" on-err)
    (fn []
      (when (fn? (.-removeEventListener instance))
        (.removeEventListener instance "message" on-msg)
        (.removeEventListener instance "error" on-err)))))

(defn- make-cleanup-fn
  [instance timers pumps detach-ref]
  (fn []
    (clear-all-timers! timers)
    (doseq [[id _] @pumps] (cancel-pump! pumps id))
    (when-let [d @detach-ref] (d))
    (when (and instance (fn? (.-terminate instance)))
      (.terminate instance))))

(defn- make-worker-ctx
  [opts instance codec state-atom timers pumps detach-ref apply!]
  {:instance     instance
   :codec        codec
   :state-atom   state-atom
   :timers       timers
   :pumps        pumps
   :on-event     (:worker/on-event opts)
   :on-status    (:worker/on-status opts)
   :on-timeout   (fn [id]
                   (swap! timers dissoc id)
                   (apply! #(proto/timeout-request % id)))
   :on-terminate (make-cleanup-fn instance timers pumps detach-ref)})

(defn spawn-worker!
  "Spawns an isolated Web Worker handle (no global singletons)."
  [{:worker/keys [codec id-fn] :as opts}]
  (let [resolved   (or codec structured-clone-codec)
        {:keys [instance blob-url]} (instantiate-source opts)
        state-atom (atom (proto/init-state
                          (assoc opts :worker/blob-url blob-url)))
        timers     (atom {})
        pumps      (atom {})
        detach-ref (volatile! nil)
        ctx-ref    (volatile! nil)
        apply!     (fn [f] (apply-transition! @ctx-ref f))
        ctx        (make-worker-ctx opts instance resolved state-atom
                                    timers pumps detach-ref apply!)]
    (vreset! ctx-ref ctx)
    (vreset! detach-ref (attach-listeners! instance resolved apply!))
    {:worker/id (:worker/id opts) :worker/instance instance
     :worker/codec resolved :worker/id-fn id-fn
     :worker/ctx ctx :worker/apply! apply!}))

(defn- resolve-msg-id!
  [state-atom id-fn explicit-id]
  (or explicit-id
      (when id-fn (id-fn))
      (let [{:keys [state] id :msg/id} (proto/next-msg-id @state-atom)]
        (reset! state-atom state)
        id)))

(defn send!
  "Sends a correlated request (1-shot RPC or streaming). Returns msg-id."
  [{:worker/keys [ctx id-fn apply!]}
   {:keys [op payload binary transfer timeout-ms
           on-stream on-success on-error on-done] :as req}]
  (let [msg-id (resolve-msg-id! (:state-atom ctx) id-fn (:msg/id req))
        meta   {:on-stream on-stream :on-success on-success
                :on-error on-error :on-done on-done}]
    (make-stream-handler msg-id req (:pumps ctx))
    (apply! #(proto/send-request
              % {:msg-id msg-id :op op :payload payload :binary binary
                 :transfer transfer :timeout-ms timeout-ms :meta meta}))
    msg-id))

(defn post-event!
  "Posts an unsolicited fire-and-forget :event envelope."
  ([handle op payload]
   (post-event! handle op payload nil))
  ([{:worker/keys [ctx]} op payload opts]
   (post-frame! (:instance ctx) (:codec ctx) (proto/event-msg op payload opts))))

(defn cancel!
  "Cancels an in-flight request, stops its stream pump, and notifies worker."
  [{:worker/keys [ctx apply!]} msg-id]
  (cancel-pump! (:pumps ctx) msg-id)
  (apply! #(proto/cancel-request % msg-id)))

(defn terminate!
  "Terminates the worker, fails all pending requests, and revokes Blob URLs."
  [{:worker/keys [apply!]}]
  (apply! proto/terminate))

(defn status
  "Returns current worker status keyword."
  [{:worker/keys [ctx]}]
  (:worker/status @(:state-atom ctx)))

(defn pending-count
  "Returns the count of currently pending requests."
  [{:worker/keys [ctx]}]
  (count (:worker/pending @(:state-atom ctx))))
