(ns cljs-worker.async
  "Opt-in core.async adapter over cljs-worker.browser.

   Keeping core.async isolated here avoids forcing it into worker bundles
   that only require cljs-worker.protocol or cljs-worker.server."
  (:require [cljs-worker.browser :as browser]
            [clojure.core.async :as a]))

(defn request-chan!
  "Sends a 1-shot RPC request and returns a channel resolving to the terminal
   envelope (:reply or :error), then closing."
  [handle req]
  (let [ch (a/chan 1)]
    (browser/send! handle
                   (assoc req
                          :on-done (fn [msg]
                                     (a/put! ch msg)
                                     (a/close! ch))))
    ch))

(defn stream-chan!
  "Sends a streaming request and returns {:msg/id id :chan ch}.

   ch receives each :stream frame followed by the terminal frame, then closes."
  ([handle req]
   (stream-chan! handle req 64))
  ([handle req buf-or-n]
   (let [ch     (a/chan buf-or-n)
         msg-id (browser/send!
                 handle
                 (assoc req
                        :on-stream (fn [msg] (a/put! ch msg))
                        :on-done   (fn [msg]
                                     (a/put! ch msg)
                                     (a/close! ch))))]
     {:msg/id msg-id
      :chan   ch})))

(defn spawn-worker-chan!
  "Spawns a worker handle paired with an :event-chan for unsolicited events.

   The event channel is automatically closed when terminate! is called."
  [{:worker/keys [event-buf on-event on-status]
    :or          {event-buf (a/sliding-buffer 64)}
    :as          opts}]
  (let [event-ch (a/chan event-buf)
        handle   (browser/spawn-worker!
                  (assoc opts
                         :worker/on-event  (fn [msg]
                                             (a/put! event-ch msg)
                                             (when on-event (on-event msg)))
                         :worker/on-status (fn [st err]
                                             (when (identical? st :terminated)
                                               (a/close! event-ch))
                                             (when on-status
                                               (on-status st err)))))]
    (assoc handle :worker/event-chan event-ch)))

(defn cancel-and-close!
  "Cancels an in-flight request on handle and closes its channel."
  [handle msg-id ch]
  (browser/cancel! handle msg-id)
  (when ch (a/close! ch)))
