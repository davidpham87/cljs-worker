(ns cljs-worker.rf
  "Opt-in Re-frame adapter supporting multiple named workers keyed by
   :worker/id. Live Worker handles stay in a private registry; only plain
   status data lives in app-db under [:cljs-worker/state worker-id]."
  (:require [cljs-worker.browser :as browser]
            [re-frame.core :as rf]))

(defonce ^:private registry (atom {}))

(defn state-path
  "Returns the isolated app-db path for worker-id."
  [worker-id]
  [:cljs-worker/state worker-id])

(defn get-handle
  "Returns the live handle map for worker-id, or nil if not started."
  [worker-id]
  (get @registry worker-id))

(rf/reg-event-db
 ::set-status
 (fn [db [_ worker-id status err]]
   (-> db
       (assoc-in (conj (state-path worker-id) :worker/status) status)
       (assoc-in (conj (state-path worker-id) :worker/error) err))))

(rf/reg-event-db
 ::inc-in-flight
 (fn [db [_ worker-id]]
   (update-in db (conj (state-path worker-id) :worker/in-flight)
              (fnil inc 0))))

(rf/reg-event-db
 ::dec-in-flight
 (fn [db [_ worker-id]]
   (update-in db (conj (state-path worker-id) :worker/in-flight)
              (fn [n] (max 0 (dec (or n 0)))))))

(rf/reg-sub
 ::state
 (fn [db [_ worker-id]]
   (get-in db (state-path worker-id)
           {:worker/status :idle :worker/in-flight 0 :worker/error nil})))

(rf/reg-sub
 ::status
 (fn [[_ worker-id]] (rf/subscribe [::state worker-id]))
 (fn [st _] (:worker/status st)))

(rf/reg-sub
 ::ready?
 (fn [[_ worker-id]] (rf/subscribe [::status worker-id]))
 (fn [st _] (identical? st :ready)))

(rf/reg-sub
 ::in-flight
 (fn [[_ worker-id]] (rf/subscribe [::state worker-id]))
 (fn [st _] (or (:worker/in-flight st) 0)))

(defn- terminate-existing!
  [worker-id]
  (when-let [prev (get @registry worker-id)]
    (swap! registry dissoc worker-id)
    (browser/terminate! prev)))

(defn- make-event-dispatcher
  [ready-op on-ready on-event]
  (fn [msg]
    (when (and on-ready (= (:msg/op msg) ready-op))
      (rf/dispatch (conj on-ready msg)))
    (when on-event
      (rf/dispatch (conj on-event msg)))))

(defn- start-worker-fx!
  [{:worker/keys [id ready-op]
    :keys        [on-ready on-event on-status]
    :or          {ready-op :worker/ready}
    :as          opts}]
  (terminate-existing! id)
  (let [ev-fn  (make-event-dispatcher ready-op on-ready on-event)
        st-fn  (fn [st err]
                 (rf/dispatch [::set-status id st err])
                 (when on-status (rf/dispatch (conj on-status st err))))
        handle (browser/spawn-worker!
                (assoc opts :worker/ready-op ready-op
                       :worker/on-event ev-fn :worker/on-status st-fn))]
    (swap! registry assoc id handle)
    (rf/dispatch [::set-status id (browser/status handle) nil])))

(defn- build-rf-send-opts
  [id {:keys [on-stream on-success on-error on-done] :as req}]
  (cond-> (dissoc req :worker/id :on-stream :on-success :on-error :on-done)
    on-stream  (assoc :on-stream #(rf/dispatch (conj on-stream %)))
    on-success (assoc :on-success #(rf/dispatch (conj on-success %)))
    on-error   (assoc :on-error #(rf/dispatch (conj on-error %)))
    true       (assoc :on-done
                      (fn [msg]
                        (rf/dispatch [::dec-in-flight id])
                        (when on-done
                          (rf/dispatch (conj on-done msg)))))))

(defn- send-worker-fx!
  [{:worker/keys [id] :keys [on-error op] :as req}]
  (if-let [handle (get @registry id)]
    (do
      (rf/dispatch [::inc-in-flight id])
      (browser/send! handle (build-rf-send-opts id req)))
    (when on-error
      (rf/dispatch
       (conj on-error
             {:msg/op    op
              :msg/kind  :error
              :msg/error {:error/code    :worker/not-initialized
                          :error/message (str "Worker not started: " id)}})))))

(defn- cancel-worker-fx!
  [{:worker/keys [id] req-id :msg/id msg-id :msg-id}]
  (when-let [handle (get @registry id)]
    (browser/cancel! handle (or req-id msg-id))))

(defn- terminate-worker-fx!
  [spec]
  (let [worker-id (if (map? spec) (:worker/id spec) spec)]
    (terminate-existing! worker-id)))

(rf/reg-fx :cljs-worker/start start-worker-fx!)
(rf/reg-fx :cljs-worker/send send-worker-fx!)
(rf/reg-fx :cljs-worker/cancel cancel-worker-fx!)
(rf/reg-fx :cljs-worker/terminate terminate-worker-fx!)
