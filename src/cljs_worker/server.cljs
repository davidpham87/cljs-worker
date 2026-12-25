(ns cljs-worker.server
  "Worker-side server helper: declarative :ops map, optional async :init
   gate with bounded queue, cooperative cancellation, and transferable replies."
  (:require [cljs-worker.browser :as browser]
            [cljs-worker.protocol :as proto]))

(def handled
  "Sentinel return value indicating the handler already sent its reply."
  ::handled)

(defn with-transfer
  "Wraps a reply payload with a zero-copy binary value and transfer list."
  [payload binary transfer]
  {::transfer-result true
   :payload          payload
   :binary           binary
   :transfer         transfer})

(defn- transfer-result?
  [v]
  (and (map? v) (::transfer-result v)))

(defn- promise-like?
  [v]
  (and v (fn? (.-then ^js v))))

(defn- post-reply!
  [scope codec req-id op value]
  (when-not (identical? value handled)
    (if (transfer-result? value)
      (browser/post-frame!
       scope codec
       (proto/reply-msg req-id op (:payload value)
                        {:binary   (:binary value)
                         :transfer (:transfer value)}))
      (browser/post-frame! scope codec (proto/reply-msg req-id op value)))))

(defn- post-error!
  [scope codec req-id op err]
  (let [msg (if (and err (.-message ^js err)) (.-message ^js err) (str err))]
    (browser/post-frame! scope codec (proto/error-msg req-id op msg))))

(defn- reject-overflow!
  [scope codec msg]
  (when-let [req-id (:msg/id msg)]
    (browser/post-frame!
     scope codec
     (proto/error-msg req-id (:msg/op msg)
                      {:error/code    :worker/not-ready
                       :error/message "Worker init queue full"}))))

(defn- make-handler-ctx
  [scope codec req-id op binary ^js cancelled]
  {:req-id     req-id
   :op         op
   :binary     binary
   :cancelled? (fn [] (.has cancelled req-id))
   :emit!      (fn
                 ([payload]
                  (when-not (.has cancelled req-id)
                    (browser/post-frame!
                     scope codec (proto/stream-msg req-id op payload))))
                 ([payload opts]
                  (when-not (.has cancelled req-id)
                    (browser/post-frame!
                     scope codec (proto/stream-msg req-id op payload opts)))))})

(defn- finish-request!
  [scope codec req-id op ^js cancelled result]
  (when-not (.has cancelled req-id)
    (post-reply! scope codec req-id op result))
  (.delete cancelled req-id))

(defn- fail-request!
  [scope codec id op ^js cancelled err]
  (when-not (.has cancelled id)
    (post-error! scope codec id op err))
  (.delete cancelled id))

(defn- invoke-op!
  [op-fn scope codec id op payload ctx ^js cancelled]
  (try
    (let [res (op-fn payload ctx)]
      (if (promise-like? res)
        (-> ^js res
            (.then #(finish-request! scope codec id op cancelled %))
            (.catch #(fail-request! scope codec id op cancelled %)))
        (finish-request! scope codec id op cancelled res)))
    (catch :default err
      (fail-request! scope codec id op cancelled err))))

(defn- run-op!
  [{:keys [ops scope codec]} ^js cancelled msg]
  (let [{:msg/keys [id op payload binary]} msg]
    (if-let [op-fn (get ops op)]
      (let [ctx (make-handler-ctx scope codec id op binary cancelled)]
        (invoke-op! op-fn scope codec id op payload ctx cancelled))
      (do
        (when-not (.has cancelled id)
          (browser/post-frame!
           scope codec
           (proto/error-msg id op {:error/code    :worker/unknown-op
                                   :error/message (str "Unknown op: " op)})))
        (.delete cancelled id)))))

(defn- handle-cancel!
  [^js cancelled on-cancel msg]
  (when-let [req-id (:msg/id msg)]
    (.add cancelled req-id)
    (when on-cancel (on-cancel req-id))))

(defn- queue-until-ready!
  [state-atom scope codec msg]
  (let [{:keys [queue accepted? dropped]}
        (proto/enqueue (:queue @state-atom) msg)]
    (swap! state-atom assoc :queue queue)
    (cond
      (not accepted?) (reject-overflow! scope codec msg)
      dropped         (reject-overflow! scope codec dropped))))

(defn- mark-ready!
  [opts state-atom ^js cancelled ready-payload]
  (let [{:keys [items queue]} (proto/drain-queue (:queue @state-atom))]
    (swap! state-atom assoc :ready? true :queue queue)
    (browser/post-frame!
     (:scope opts) (:codec opts)
     (proto/event-msg (:ready-op opts) (or ready-payload {})))
    (doseq [msg items]
      (when-not (.has cancelled (:msg/id msg))
        (run-op! opts cancelled msg)))))

(defn- run-init!
  [{:keys [init scope codec init-error-op] :as opts} state-atom cancelled]
  (if-not init
    (mark-ready! opts state-atom cancelled {})
    (try
      (let [res (init)]
        (if (promise-like? res)
          (-> ^js res
              (.then #(mark-ready! opts state-atom cancelled %))
              (.catch #(post-error! scope codec nil init-error-op %)))
          (mark-ready! opts state-atom cancelled res)))
      (catch :default err
        (post-error! scope codec nil init-error-op err)))))

(defn- route-message!
  [{:keys [scope codec] :as srv-opts} state-atom cancelled on-cancel msg]
  (cond
    (identical? (:msg/kind msg) :cancel)
    (handle-cancel! cancelled on-cancel msg)
    (:ready? @state-atom)
    (run-op! srv-opts cancelled msg)
    :else
    (queue-until-ready! state-atom scope codec msg)))

(defn- make-on-message
  [{:keys [scope codec] :as srv-opts} state-atom cancelled on-cancel]
  (fn [^js e]
    (let [decoded (try
                    {:ok true :msg (browser/decode-frame codec (.-data e))}
                    (catch :default err
                      {:ok false :err err}))]
      (if (:ok decoded)
        (route-message! srv-opts state-atom cancelled on-cancel (:msg decoded))
        (post-error! scope codec nil :worker/decode-error (:err decoded))))))

(defn- normalize-server-opts
  [{:keys [ops codec scope ready-op init init-queue-max init-overflow
           on-cancel init-error-op]}]
  (let [target (or scope js/self)]
    {:ops           ops
     :scope         target
     :codec         (or codec browser/structured-clone-codec)
     :ready-op      (or ready-op :worker/ready)
     :init          init
     :init-error-op (or init-error-op :worker/init-error)
     :init-q-max    (or init-queue-max 64)
     :init-overflow (or init-overflow :reject)
     :on-cancel     on-cancel}))

(defn serve-worker!
  "Starts a worker-side server (:ops, :codec, :scope, :ready-op, :init,
   :init-queue-max, :init-overflow, :on-cancel)."
  [opts]
  (let [{:keys [scope codec init-q-max init-overflow on-cancel] :as s}
        (normalize-server-opts opts)
        cancelled  (js/Set.)
        state-atom (atom {:ready? false
                          :queue  (proto/init-queue init-q-max init-overflow)})
        on-msg     (make-on-message s state-atom cancelled on-cancel)]
    (.addEventListener scope "message" on-msg)
    (run-init! s state-atom cancelled)
    {:stop!       #(when (fn? (.-removeEventListener scope))
                     (.removeEventListener scope "message" on-msg))
     :emit-event! #(browser/post-frame! scope codec (proto/event-msg %1 %2))
     :state-atom  state-atom}))
