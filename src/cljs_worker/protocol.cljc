(ns cljs-worker.protocol
  "Pure .cljc Web Worker envelope protocol, bounded queue, and state machine.

   Zero DOM, Re-frame, core.async, Transit, or Malli dependencies.")

(def msg-kinds
  "Valid envelope :msg/kind keywords."
  #{:request :stream :reply :error :event :cancel})

(def transfer-frame-tag
  "Tag identifying two-part [tag encoded-header binary] wire frames."
  "__cw_t__")

(defn terminal-kind?
  "Returns true when msg-kind always ends a pending request."
  [msg-kind]
  (or (identical? msg-kind :reply)
      (identical? msg-kind :error)
      (identical? msg-kind :cancel)))

(defn terminal?
  "Returns true when msg terminates a pending request."
  [{:msg/keys [kind done?]}]
  (cond
    (terminal-kind? kind) true
    (identical? kind :stream) (true? done?)
    :else false))

(defn normalize-error
  "Normalizes an error map, string, or value into an open :msg/error map."
  ([err]
   (normalize-error :worker/error err))
  ([default-code err]
   (cond
     (and (map? err) (:error/code err)) err
     (map? err) (assoc err :error/code default-code)
     (string? err) {:error/code default-code :error/message err}
     :else {:error/code default-code :error/message (str err)})))

(defn- merge-opts
  [msg opts]
  (let [extra (dissoc opts :msg/id :msg/op :msg/kind :msg/reply-to)]
    (cond-> msg
      (contains? opts :binary)
      (-> (dissoc :binary) (assoc :msg/binary (:binary opts)))
      (seq (:transfer opts))
      (-> (dissoc :transfer) (assoc :msg/transfer (vec (:transfer opts))))
      (seq extra)
      (merge (dissoc extra :binary :transfer)))))

(defn request-msg
  "Builds a correlated :request envelope."
  ([msg-id op payload]
   (request-msg msg-id op payload nil))
  ([msg-id op payload opts]
   (cond-> {:msg/id       msg-id
            :msg/op       op
            :msg/kind     :request
            :msg/reply-to nil
            :msg/payload  payload}
     (seq opts) (merge-opts opts))))

(defn stream-msg
  "Builds a :stream envelope (non-terminal unless :msg/done? is true)."
  ([reply-to op payload]
   (stream-msg reply-to op payload nil))
  ([reply-to op payload opts]
   (cond-> {:msg/op       op
            :msg/kind     :stream
            :msg/reply-to reply-to
            :msg/payload  payload
            :msg/done?    (boolean (:msg/done? opts))}
     (seq opts) (merge-opts opts))))

(defn reply-msg
  "Builds a terminal :reply envelope."
  ([reply-to op payload]
   (reply-msg reply-to op payload nil))
  ([reply-to op payload opts]
   (cond-> {:msg/op       op
            :msg/kind     :reply
            :msg/reply-to reply-to
            :msg/payload  payload
            :msg/done?    true}
     (seq opts) (merge-opts opts))))

(defn error-msg
  "Builds a terminal :error envelope."
  ([reply-to op err]
   (error-msg reply-to op err nil))
  ([reply-to op err opts]
   (cond-> {:msg/op       op
            :msg/kind     :error
            :msg/reply-to reply-to
            :msg/error    (normalize-error err)
            :msg/done?    true}
     (seq opts) (merge-opts opts))))

(defn event-msg
  "Builds an unsolicited :event envelope."
  ([op payload]
   (event-msg op payload nil))
  ([op payload opts]
   (cond-> {:msg/op       op
            :msg/kind     :event
            :msg/reply-to nil
            :msg/payload  payload}
     (seq opts) (merge-opts opts))))

(defn cancel-msg
  "Builds a :cancel envelope targeting msg-id."
  [msg-id]
  {:msg/id       msg-id
   :msg/op       :worker/cancel
   :msg/kind     :cancel
   :msg/reply-to nil})

;; ---------------------------------------------------------------------------
;; Pure bounded queue (used by server pre-:init buffering)
;; ---------------------------------------------------------------------------

(defn init-queue
  "Creates a bounded FIFO queue with :drop-oldest or :reject overflow."
  ([]
   (init-queue 64 :reject))
  ([max-size overflow]
   {:queue/max-size (max 1 (long (or max-size 64)))
    :queue/overflow (if (= overflow :drop-oldest) :drop-oldest :reject)
    :queue/items    []
    :queue/dropped  0}))

(defn enqueue
  "Enqueues item. Returns {:queue q' :accepted? bool :dropped item-or-nil}."
  [{:queue/keys [max-size overflow items] :as q} item]
  (if (< (count items) max-size)
    {:queue     (update q :queue/items conj item)
     :accepted? true
     :dropped   nil}
    (if (= overflow :drop-oldest)
      {:queue     (-> q
                      (assoc :queue/items (conj (subvec items 1) item))
                      (update :queue/dropped inc))
       :accepted? true
       :dropped   (first items)}
      {:queue     (update q :queue/dropped inc)
       :accepted? false
       :dropped   item})))

(defn drain-queue
  "Removes and returns all queued items."
  [{:queue/keys [items] :as q}]
  {:items items
   :queue (assoc q :queue/items [])})

;; ---------------------------------------------------------------------------
;; Pure client-side worker state machine (state, event -> {:state :effects})
;; ---------------------------------------------------------------------------

(defn init-state
  "Creates an initial pure worker state map."
  ([]
   (init-state {}))
  ([opts]
   {:worker/id                   (:worker/id opts)
    :worker/status               (or (:worker/status opts) :starting)
    :worker/ready-op             (or (:worker/ready-op opts) :worker/ready)
    :worker/id-prefix            (:worker/id-prefix opts)
    :worker/next-id              1
    :worker/pending              {}
    :worker/error                nil
    :worker/blob-url             (:worker/blob-url opts)
    :worker/revoke-blob-on-ready? (if (contains? opts :worker/revoke-blob-on-ready?)
                                    (boolean (:worker/revoke-blob-on-ready? opts))
                                    true)}))

(defn next-msg-id
  "Allocates the next monotonic string ID for a worker state."
  [{:worker/keys [next-id id-prefix] :as state}]
  (let [id (if id-prefix
             (str id-prefix "-" next-id)
             (str next-id))]
    {:state  (assoc state :worker/next-id (inc next-id))
     :msg/id id}))

(defn- maybe-revoke-blob
  [{:worker/keys [blob-url revoke-blob-on-ready?] :as state} effects]
  (if (and blob-url revoke-blob-on-ready?)
    {:state   (assoc state :worker/blob-url nil)
     :effects (conj effects [:fx/revoke-blob blob-url])}
    {:state state :effects effects}))

(defn- build-request-effects
  [msg-id op payload binary transfer timeout-ms]
  (let [has-timeout? (and (number? timeout-ms) (pos? timeout-ms))
        msg          (request-msg msg-id op payload
                                  (cond-> {}
                                    (some? binary) (assoc :binary binary)
                                    (seq transfer) (assoc :transfer transfer)))
        post-fx      [:fx/post msg]]
    {:has-timeout? has-timeout?
     :effects      (if has-timeout?
                     [post-fx [:fx/schedule-timeout msg-id timeout-ms]]
                     [post-fx])}))

(defn send-request
  "Registers a pending request and emits :fx/post (+ optional timeout)."
  [state {:keys [msg-id op payload binary transfer timeout-ms meta]}]
  (let [{state1 :state id :msg/id} (if msg-id
                                     {:state state :msg/id msg-id}
                                     (next-msg-id state))
        {:keys [has-timeout? effects]}
        (build-request-effects id op payload binary transfer timeout-ms)
        entry {:req/id           id
               :req/op           op
               :req/has-timeout? has-timeout?
               :req/meta         meta}]
    {:state   (assoc-in state1 [:worker/pending id] entry)
     :msg/id  id
     :effects effects}))

(defn- settle-entry
  [state req-id entry msg]
  (let [state'  (update state :worker/pending dissoc req-id)
        base-fx (if (:req/has-timeout? entry)
                  [[:fx/cancel-timeout req-id]]
                  [])]
    {:state   state'
     :effects (conj base-fx [:fx/settle req-id msg (:req/meta entry)])}))

(defn- handle-reply-msg
  [state msg reply-id]
  (if-let [entry (get-in state [:worker/pending reply-id])]
    (if (terminal? msg)
      (settle-entry state reply-id entry msg)
      {:state   state
       :effects [[:fx/stream reply-id msg (:req/meta entry)]]})
    {:state state :effects []}))

(defn- handle-event-msg
  [{:worker/keys [ready-op] :as state} {:msg/keys [op] :as msg}]
  (if (and ready-op (= op ready-op))
    (-> state
        (assoc :worker/status :ready :worker/error nil)
        (maybe-revoke-blob [[:fx/emit-event msg]]))
    {:state   state
     :effects [[:fx/emit-event msg]]}))

(defn receive-msg
  "Processes a decoded inbound envelope without mutating or throwing."
  [state msg]
  (if-not (map? msg)
    {:state   state
     :effects [[:fx/emit-event
                (error-msg nil :worker/invalid-message
                           "Inbound worker message must be a map")]]}
    (if-let [reply-id (:msg/reply-to msg)]
      (handle-reply-msg state msg reply-id)
      (handle-event-msg state msg))))

(defn receive-decode-error
  "Emits a :worker/decode-error event without disturbing pending requests."
  [state err]
  {:state   state
   :effects [[:fx/emit-event
              (error-msg nil :worker/decode-error
                         (normalize-error :worker/decode-error err))]]})

(defn cancel-request
  "Cancels an in-flight request once; no-op when already settled."
  [state req-id]
  (if-let [entry (get-in state [:worker/pending req-id])]
    (let [state'  (update state :worker/pending dissoc req-id)
          cancel  (error-msg req-id (:req/op entry)
                             {:error/code    :worker/cancelled
                              :error/message "Request cancelled"})
          base-fx (if (:req/has-timeout? entry)
                    [[:fx/cancel-timeout req-id]]
                    [])]
      {:state   state'
       :effects (into base-fx
                      [[:fx/settle req-id cancel (:req/meta entry)]
                       [:fx/post (cancel-msg req-id)]])})
    {:state state :effects []}))

(defn timeout-request
  "Times out an in-flight request once; no-op when already settled."
  [state req-id]
  (if-let [entry (get-in state [:worker/pending req-id])]
    (let [state' (update state :worker/pending dissoc req-id)
          err    (error-msg req-id (:req/op entry)
                            {:error/code    :worker/timeout
                             :error/message "Request timed out"})]
      {:state   state'
       :effects [[:fx/settle req-id err (:req/meta entry)]]})
    {:state state :effects []}))

(defn- fail-pending-effects
  [pending error-code message]
  (reduce-kv
   (fn [acc req-id entry]
     (let [err (error-msg req-id (:req/op entry)
                          {:error/code    error-code
                           :error/message message})
           fx  (if (:req/has-timeout? entry)
                 [[:fx/cancel-timeout req-id]
                  [:fx/settle req-id err (:req/meta entry)]]
                 [[:fx/settle req-id err (:req/meta entry)]])]
       (into acc fx)))
   []
   pending))

(defn fail-worker
  "Transitions worker to :error, fails all pending requests, and emits event."
  [state err]
  (let [norm-err  (normalize-error :worker/error err)
        msg-text  (or (:error/message norm-err) "Worker error")
        pending   (:worker/pending state)
        settle-fx (fail-pending-effects pending :worker/error msg-text)
        err-event (error-msg nil :worker/error norm-err)
        state1    (assoc state
                         :worker/status :error
                         :worker/error norm-err
                         :worker/pending {})
        effects   (conj settle-fx [:fx/emit-event err-event])]
    (maybe-revoke-blob state1 effects)))

(defn terminate
  "Transitions worker to :terminated, fails pending requests, revokes blob."
  [state]
  (let [pending   (:worker/pending state)
        settle-fx (fail-pending-effects pending :worker/terminated
                                        "Worker terminated")
        blob-url  (:worker/blob-url state)
        state1    (assoc state
                         :worker/status :terminated
                         :worker/blob-url nil
                         :worker/pending {})
        effects   (cond-> settle-fx
                    blob-url (conj [:fx/revoke-blob blob-url])
                    true     (conj [:fx/terminate]))]
    {:state state1 :effects effects}))
