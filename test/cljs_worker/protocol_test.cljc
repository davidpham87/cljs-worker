(ns cljs-worker.protocol-test
  "Pure .cljc property-based and unit tests for cljs-worker.protocol."
  (:require [cljs-worker.protocol :as proto]
            [cljs-worker.spec :as spec]
            [clojure.set :as cset]
            [clojure.test :refer [deftest is testing]]
            [clojure.test.check.clojure-test :refer [defspec]]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [malli.generator :as mg]))

(def ^:private op-gen
  (gen/elements [:compute/solve :db/query :ai/generate :io/export]))

(def ^:private action-gen
  (gen/one-of
   [(gen/tuple (gen/return :send) op-gen gen/boolean)
    (gen/tuple (gen/return :stream) gen/nat gen/boolean)
    (gen/tuple (gen/return :reply) gen/nat)
    (gen/tuple (gen/return :error) gen/nat)
    (gen/tuple (gen/return :cancel) gen/nat)
    (gen/tuple (gen/return :timeout) gen/nat)
    (gen/return [:decode-err])
    (gen/return [:ready])
    (gen/return [:fail])
    (gen/return [:terminate])]))

(defn- pick-id
  [ids idx]
  (when (seq ids)
    (nth ids (mod idx (count ids)))))

(defn- record-settlements
  [settled effects]
  (reduce (fn [acc [k id]]
            (if (identical? k :fx/settle)
              (update acc id (fnil inc 0))
              acc))
          settled
          effects))

(defn- apply-res
  [acc res]
  {:state   (:state res)
   :sent    (:sent acc)
   :settled (record-settlements (:settled acc) (:effects res))})

(defn- apply-targeted
  [{:keys [state sent] :as acc} idx f]
  (if-let [id (pick-id sent idx)]
    (apply-res acc (f state id))
    acc))

(def ^:private action-handlers
  {:send       (fn [{:keys [state sent settled]} [_ op timed?]]
                 (let [res (proto/send-request
                            state {:op op :payload {:n (count sent)}
                                   :timeout-ms (when timed? 100)})]
                   {:state (:state res) :sent (conj sent (:msg/id res))
                    :settled settled}))
   :stream     (fn [acc [_ idx done?]]
                 (apply-targeted acc idx
                                 #(proto/receive-msg
                                   %1 (proto/stream-msg %2 :op {:t 1}
                                                        {:msg/done? done?}))))
   :reply      (fn [acc [_ idx]]
                 (apply-targeted acc idx
                                 #(proto/receive-msg
                                   %1 (proto/reply-msg %2 :op {:ok true}))))
   :error      (fn [acc [_ idx]]
                 (apply-targeted acc idx
                                 #(proto/receive-msg
                                   %1 (proto/error-msg %2 :op "boom"))))
   :cancel     (fn [acc [_ idx]] (apply-targeted acc idx proto/cancel-request))
   :timeout    (fn [acc [_ idx]] (apply-targeted acc idx proto/timeout-request))
   :decode-err (fn [acc _] (apply-res acc (proto/receive-decode-error
                                           (:state acc) "bad frame")))
   :ready      (fn [acc _] (apply-res acc (proto/receive-msg
                                           (:state acc)
                                           (proto/event-msg :worker/ready {}))))
   :fail       (fn [acc _] (apply-res acc (proto/fail-worker
                                           (:state acc) "crash")))
   :terminate  (fn [acc _] (apply-res acc (proto/terminate (:state acc))))})

(defn- step-action
  [acc action]
  ((get action-handlers (first action)) acc action))

(defspec no-double-settle-and-valid-state 100
  (prop/for-all [actions (gen/vector action-gen 1 40)]
    (let [init        {:state (proto/init-state {:worker/id :pbt})
                       :sent [] :settled {}}
          fin         (reduce step-action init actions)
          st          (:state fin)
          max-settle  (if (seq (:settled fin)) (apply max (vals (:settled fin))) 0)
          pending-ids (set (keys (:worker/pending st)))
          settled-ids (set (keys (:settled fin)))]
      (and (spec/valid-state? st)
           (<= max-settle 1)
           (empty? (cset/intersection pending-ids settled-ids))))))

(defn- stream-step
  [{:keys [state streams settled]} i id]
  (let [r  (proto/receive-msg state (proto/stream-msg id :ai/gen i))
        fx (:effects r)]
    {:state   (:state r)
     :streams (+ streams (count (filter #(= :fx/stream (first %)) fx)))
     :settled (+ settled (count (filter #(= :fx/settle (first %)) fx)))}))

(defspec streaming-keeps-pending-until-terminal 60
  (prop/for-all [n (gen/choose 1 15)
                 timed? gen/boolean]
    (let [{s1 :state id :msg/id}
          (proto/send-request (proto/init-state)
                              {:op :ai/gen :payload {}
                               :timeout-ms (when timed? 500)})
          mid  (reduce #(stream-step %1 %2 id)
                       {:state s1 :streams 0 :settled 0}
                       (range n))
          done (proto/receive-msg (:state mid)
                                  (proto/reply-msg id :ai/gen :ok))]
      (and (= n (:streams mid))
           (zero? (:settled mid))
           (contains? (:worker/pending (:state mid)) id)
           (empty? (:worker/pending (:state done)))
           (= 1 (count (filter #(= :fx/settle (first %)) (:effects done))))))))

(defspec decode-error-never-disturbs-pending 50
  (prop/for-all [n (gen/choose 1 10)
                 err gen/string-ascii]
    (let [s1  (reduce (fn [s i]
                        (:state (proto/send-request s {:op :op/a :payload i})))
                      (proto/init-state)
                      (range n))
          res (proto/receive-decode-error s1 err)]
      (and (= (:worker/pending s1) (:worker/pending (:state res)))
           (= :fx/emit-event (ffirst (:effects res)))))))

(defspec envelope-open-map-and-malli-schema 60
  (prop/for-all [op op-gen
                 extra-val gen/string-ascii]
    (let [req (proto/request-msg "1" op {:x 1} {:app/trace extra-val})
          stm (proto/stream-msg "1" op "tok" {:app/trace extra-val})
          rep (proto/reply-msg "1" op {:ok true} {:app/trace extra-val})
          err (proto/error-msg "1" op "fail" {:app/trace extra-val})]
      (and (every? spec/valid-envelope? [req stm rep err])
           (every? #(= extra-val (:app/trace %)) [req stm rep err])))))

(defspec malli-generated-states-valid 40
  (prop/for-all [st (mg/generator spec/WorkerState)]
    (spec/valid-state? st)))

(defspec bounded-queue-invariants 60
  (prop/for-all [max-sz (gen/choose 1 10)
                 items (gen/vector gen/int 1 30)
                 overflow (gen/elements [:reject :drop-oldest])]
    (let [final    (reduce (fn [q x] (:queue (proto/enqueue q x)))
                           (proto/init-queue max-sz overflow)
                           items)
          expected (if (= overflow :drop-oldest)
                     (vec (take-last max-sz items))
                     (vec (take max-sz items)))
          drained  (proto/drain-queue final)]
      (and (<= (count (:queue/items final)) max-sz)
           (= expected (:items drained))
           (empty? (:queue/items (:queue drained)))
           (= (max 0 (- (count items) max-sz))
              (:queue/dropped final))))))

(deftest ready-revokes-blob-and-crash-emits-event
  (testing "ready event revokes blob URL once"
    (let [s0 (proto/init-state {:worker/blob-url "blob:test"})
          r1 (proto/receive-msg s0 (proto/event-msg :worker/ready {}))
          r2 (proto/receive-msg (:state r1) (proto/event-msg :worker/ready {}))]
      (is (= :ready (:worker/status (:state r1))))
      (is (some #(= [:fx/revoke-blob "blob:test"] %) (:effects r1)))
      (is (not-any? #(= :fx/revoke-blob (first %)) (:effects r2)))))
  (testing "fail-worker fails pending and emits error event"
    (let [{s1 :state id :msg/id}
          (proto/send-request (proto/init-state)
                              {:op :x :payload 1 :timeout-ms 100})
          res (proto/fail-worker s1 "boom")]
      (is (= :error (:worker/status (:state res))))
      (is (empty? (:worker/pending (:state res))))
      (is (some #(= [:fx/cancel-timeout id] %) (:effects res)))
      (is (some #(= :fx/settle (first %)) (:effects res)))
      (is (some #(= :fx/emit-event (first %)) (:effects res))))))
