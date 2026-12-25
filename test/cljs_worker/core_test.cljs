(ns cljs-worker.core-test
  "CLJS unit and integration tests using mock Worker & scope pairs."
  (:require [cljs-worker.async :as wa]
            [cljs-worker.browser :as wb]
            [cljs-worker.protocol :as proto]
            [cljs-worker.rf :as wrf]
            [cljs-worker.server :as ws]
            [clojure.core.async :as a]
            [clojure.test :refer [async deftest is testing]]
            [cognitect.transit :as t]
            [re-frame.core :as rf]
            [re-frame.registrar :as rf-reg]))

(def ^:private transit-codec
  (let [w (t/writer :json)
        r (t/reader :json)]
    {:encode #(t/write w %)
     :decode #(t/read r %)}))

(defn- make-event-target
  []
  (let [listeners (atom {})]
    {:listeners listeners
     :emit!     (fn [ev data]
                  (doseq [cb (get @listeners ev)]
                    (cb #js {"data" data "message" data})))
     :add!      (fn [ev cb]
                  (swap! listeners update ev (fnil conj []) cb))
     :rem!      (fn [ev cb]
                  (swap! listeners update ev
                         (fn [xs] (vec (remove #(= % cb) xs)))))}))

(defn- make-endpoint
  [self-et peer-et transfers term-atom]
  (let [post (fn
               ([data] ((:emit! peer-et) "message" data))
               ([data tx]
                (swap! transfers conj tx)
                ((:emit! peer-et) "message" data)))]
    (cond-> #js {"addEventListener"    (:add! self-et)
                 "removeEventListener" (:rem! self-et)
                 "postMessage"         post}
      term-atom (doto (aset "terminate" #(reset! term-atom true))))))

(defn- make-mock-pair
  []
  (let [client-et   (make-event-target)
        server-et   (make-event-target)
        terminated? (atom false)
        transfers   (atom [])]
    {:worker      (make-endpoint client-et server-et transfers terminated?)
     :scope       (make-endpoint server-et client-et transfers nil)
     :client-emit (:emit! client-et)
     :terminated? terminated?
     :transfers   transfers}))

(deftest two-part-transferable-transit-round-trip
  (testing "Transit header carries zero-copy Uint8Array via :msg/binary"
    (let [bytes   (js/Uint8Array. #js [10 20 30 40])
          buf     (.-buffer bytes)
          msg     (proto/reply-msg "r1" :db/export {:rows 4}
                                   {:binary buf :transfer [buf]})
          frame   (wb/encode-frame transit-codec msg)
          decoded (wb/decode-frame transit-codec (.-data frame))]
      (is (js/Array.isArray (.-transfer frame)))
      (is (identical? buf (aget (.-transfer frame) 0)))
      (is (= {:rows 4} (:msg/payload decoded)))
      (is (identical? buf (:msg/binary decoded)))
      (is (not (contains? decoded :msg/transfer))))))

(deftest shallow-js-codec-preserves-opaque-payload
  (testing "shallow JS adapter translates headers without deep js->clj"
    (let [opaque #js {"scores" (js/Float32Array. #js [0.25 0.75])}
          raw    #js {"type" "decision-results" "reqId" "d-1"
                      "scores" (.-scores opaque)}
          codec  (wb/make-shallow-js-codec
                  {:to-wire   (fn [m] #js {"type" (name (:msg/op m))
                                           "reqId" (:msg/id m)})
                   :from-wire (fn [^js r]
                                {:msg/op       (keyword "ai" (.-type r))
                                 :msg/kind     :reply
                                 :msg/reply-to (.-reqId r)
                                 :msg/payload  (.-scores r)
                                 :msg/done?    true})})
          out    (wb/decode-frame codec raw)]
      (is (= :ai/decision-results (:msg/op out)))
      (is (= "d-1" (:msg/reply-to out)))
      (is (identical? (.-scores opaque) (:msg/payload out))))))

(deftest server-and-browser-rpc-stream-transfer-test
  (testing "serve-worker! handles RPC, streaming, and transferable reply"
    (let [{:keys [worker scope transfers]} (make-mock-pair)
          srv (ws/serve-worker!
               {:scope scope
                :codec transit-codec
                :ops   {:math/double (fn [{:keys [n]} _] {:n (* 2 n)})
                        :ai/stream   (fn [{:keys [toks]} {:keys [emit!]}]
                                       (doseq [t toks] (emit! {:text t}))
                                       {:count (count toks)})
                        :db/export   (fn [_ _]
                                       (let [u8 (js/Uint8Array. #js [1 2 3])]
                                         (ws/with-transfer
                                           {:len 3} (.-buffer u8)
                                           [(.-buffer u8)])))}})
          h   (wb/spawn-worker!
               {:worker/id     :t1
                :worker/source {:source/type :factory :source/fn (fn [_] worker)}
                :worker/codec  transit-codec})
          got (atom {})]
      (wb/send! h {:op :math/double :payload {:n 21}
                   :on-success #(swap! got assoc :double (:msg/payload %))})
      (wb/send! h {:op :ai/stream :payload {:toks ["a" "b" "c"]}
                   :on-stream  #(swap! got update :chunks (fnil conj [])
                                       (get-in % [:msg/payload :text]))
                   :on-success #(swap! got assoc :stream-done (:msg/payload %))})
      (wb/send! h {:op :db/export :payload {}
                   :on-success #(swap! got assoc :bin (:msg/binary %))})
      (is (= {:n 42} (:double @got)))
      (is (= ["a" "b" "c"] (:chunks @got)))
      (is (= {:count 3} (:stream-done @got)))
      (is (instance? js/ArrayBuffer (:bin @got)))
      (is (= 1 (count @transfers)))
      (wb/terminate! h)
      ((:stop! srv)))))

(deftest server-init-gate-and-bounded-overflow-test
  (testing "requests queue until :init resolves and reject past max"
    (async done
      (let [{:keys [worker scope]} (make-mock-pair)
            resolve-init (atom nil)
            init-p       (js/Promise. (fn [res _] (reset! resolve-init res)))
            srv          (ws/serve-worker!
                          {:scope          scope
                           :init           (fn [] init-p)
                           :init-queue-max 1
                           :init-overflow  :reject
                           :ops            {:ping (fn [p _] p)}})
            results      (atom [])
            h            (wb/spawn-worker!
                          {:worker/id     :init-t
                           :worker/source {:source/type :factory
                                           :source/fn   (fn [_] worker)}})]
        (wb/send! h {:op :ping :payload :first
                     :on-done #(swap! results conj %)})
        (wb/send! h {:op :ping :payload :second
                     :on-done #(swap! results conj %)})
        (is (= 1 (count @results)))
        (is (= :worker/not-ready (get-in (first @results) [:msg/error :error/code])))
        (@resolve-init {:tier :opfs})
        (js/setTimeout
         (fn []
           (is (= :ready (wb/status h)))
           (is (= :first (:msg/payload (second @results))))
           (wb/terminate! h)
           ((:stop! srv))
           (done))
         20)))))

(deftest server-cooperative-cancel-and-decode-isolation
  (testing "cancel marks cancelled? true and suppresses trailing reply"
    (let [{:keys [worker scope client-emit]} (make-mock-pair)
          cancelled-seen (atom [])
          saved-ctx      (atom nil)
          srv            (ws/serve-worker!
                          {:scope     scope
                           :codec     transit-codec
                           :on-cancel #(swap! cancelled-seen conj %)
                           :ops       {:slow (fn [_ ctx]
                                               (reset! saved-ctx ctx)
                                               ws/handled)}})
          events         (atom [])
          replies        (atom [])
          h              (wb/spawn-worker!
                          {:worker/id       :c-t
                           :worker/codec    transit-codec
                           :worker/on-event #(swap! events conj %)
                           :worker/source   {:source/type :factory
                                             :source/fn   (fn [_] worker)}})
          id             (wb/send! h {:op :slow :payload {}
                                      :on-done #(swap! replies conj %)})]
      (client-emit "message" "<<<not-transit>>>")
      (is (= :worker/decode-error (:msg/op (first @events))))
      (is (= 1 (wb/pending-count h)))
      (wb/cancel! h id)
      (is (= [id] @cancelled-seen))
      (is (true? ((:cancelled? @saved-ctx))))
      ((:emit! @saved-ctx) {:text "ignored-after-cancel"})
      (is (= 1 (count @replies)))
      (is (= :worker/cancelled (get-in (first @replies) [:msg/error :error/code])))
      (wb/terminate! h)
      ((:stop! srv)))))

(deftest async-adapter-request-and-stream-channels
  (testing "request-chan! and stream-chan! integrate cleanly with core.async"
    (async done
      (let [{:keys [worker scope]} (make-mock-pair)
            h   (wa/spawn-worker-chan!
                 {:worker/id     :async-t
                  :worker/source {:source/type :factory
                                  :source/fn   (fn [_] worker)}})
            srv (ws/serve-worker!
                 {:scope scope
                  :ops   {:echo (fn [p _] p)
                          :gen  (fn [_ {:keys [emit!]}]
                                  (emit! "h")
                                  (emit! "i")
                                  "hi")}})
            r-ch (wa/request-chan! h {:op :echo :payload {:k 7}})
            {s-ch :chan} (wa/stream-chan! h {:op :gen :payload {}})]
        (a/go
          (let [ev (a/<! (:worker/event-chan h))
                r  (a/<! r-ch)
                c1 (a/<! s-ch)
                c2 (a/<! s-ch)
                c3 (a/<! s-ch)
                c4 (a/<! s-ch)]
            (is (= :worker/ready (:msg/op ev)))
            (is (= {:k 7} (:msg/payload r)))
            (is (= ["h" "i" "hi"] (map :msg/payload [c1 c2 c3])))
            (is (nil? c4))
            (wb/terminate! h)
            ((:stop! srv))
            (done)))))))

(deftest stream-pump-coalesces-concat-and-latest
  (testing "coalescing pump joins strings once and keeps latest value"
    (async done
      (let [joined (atom [])
            latest (atom [])
            p-cat  (wb/create-stream-pump
                    {:mode :ms :flush-ms 10 :strategy :concat
                     :on-flush #(swap! joined conj %)})
            p-lat  (wb/create-stream-pump
                    {:mode :ms :flush-ms 10 :strategy :latest
                     :on-flush #(swap! latest conj %)})]
        ((:push! p-cat) "foo")
        ((:push! p-cat) " ")
        ((:push! p-cat) "bar")
        ((:push! p-lat) 10)
        ((:push! p-lat) 50)
        ((:push! p-lat) 100)
        (js/setTimeout
         (fn []
           (is (= ["foo bar"] @joined))
           (is (= [100] @latest))
           (done))
         30)))))

(deftest rf-adapter-multi-worker-isolation
  (testing "rf adapter isolates multiple workers under [:cljs-worker/state id]"
    (async done
      (let [m1       (make-mock-pair)
            m2       (make-mock-pair)
            got      (atom {})
            start-fx (rf-reg/get-handler :fx :cljs-worker/start)
            send-fx  (rf-reg/get-handler :fx :cljs-worker/send)
            term-fx  (rf-reg/get-handler :fx :cljs-worker/terminate)]
        (rf/reg-event-db ::save (fn [db [_ k msg]]
                                  (swap! got assoc k (:msg/payload msg))
                                  db))
        (rf/dispatch-sync [::wrf/set-status :w1 :idle nil])
        (rf/dispatch-sync [::wrf/set-status :w2 :idle nil])
        (start-fx {:worker/id     :w1
                   :worker/source {:source/type :factory
                                   :source/fn   (fn [_] (:worker m1))}})
        (start-fx {:worker/id     :w2
                   :worker/source {:source/type :factory
                                   :source/fn   (fn [_] (:worker m2))}})
        (let [s1 (ws/serve-worker! {:scope (:scope m1) :ops {:id (fn [_ _] :w1)}})
              s2 (ws/serve-worker! {:scope (:scope m2) :ops {:id (fn [_ _] :w2)}})]
          (send-fx {:worker/id :w1 :op :id :payload {} :on-success [::save :a]})
          (send-fx {:worker/id :w2 :op :id :payload {} :on-success [::save :b]})
          (js/setTimeout
           (fn []
             (is (= {:a :w1 :b :w2} @got))
             (is (= :ready @(rf/subscribe [::wrf/status :w1])))
             (is (= :ready @(rf/subscribe [::wrf/status :w2])))
             (is (= 0 @(rf/subscribe [::wrf/in-flight :w1])))
             (term-fx :w1)
             (term-fx :w2)
             ((:stop! s1))
             ((:stop! s2))
             (done))
           20))))))
