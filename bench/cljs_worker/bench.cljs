(ns cljs-worker.bench
  "Micro-benchmarks for cljs-worker hot paths (run via `npm run bench`)."
  (:require [cljs-worker.browser :as wb]
            [cljs-worker.protocol :as proto]
            [cognitect.transit :as t]))

(def ^:private transit-codec
  (let [w (t/writer :json)
        r (t/reader :json)]
    {:encode #(t/write w %)
     :decode #(t/read r %)}))

(defn- now-ms
  []
  (if (and (exists? js/performance) (fn? (.-now js/performance)))
    (.now js/performance)
    (js/Date.now)))

(defn- time-ms
  [label f]
  (let [t0 (now-ms)
        _  (f)
        dt (- (now-ms) t0)]
    (println (str "  " label ": " (.toFixed dt 2) " ms"))
    dt))

(defn- bench-ids
  []
  (println "\n[1] ID generation (20,000 IDs)")
  (time-ms "monotonic counter"
           (fn []
             (loop [s (proto/init-state) i 0]
               (when (< i 20000)
                 (recur (:state (proto/next-msg-id s)) (inc i))))))
  (time-ms "str(random-uuid)"
           (fn []
             (dotimes [_ 20000] (str (random-uuid))))))

(defn- bench-encode-codecs
  []
  (println "\n[2] Small RPC envelope encode+decode (5,000 round-trips)")
  (let [msg (proto/request-msg "1" :compute/solve {:n 42 :tag "ok"})]
    (time-ms "structured-clone"
             (fn []
               (dotimes [_ 5000]
                 (let [f (wb/encode-frame wb/structured-clone-codec msg)]
                   (wb/decode-frame wb/structured-clone-codec (.-data f))))))
    (time-ms "transit-json (reused r/w)"
             (fn []
               (dotimes [_ 5000]
                 (let [f (wb/encode-frame transit-codec msg)]
                   (wb/decode-frame transit-codec (.-data f))))))))

(defn- bench-binary
  [byte-count label]
  (println (str "\n[3] Binary payload " label))
  (let [u8  (js/Uint8Array. byte-count)
        buf (.-buffer u8)]
    (time-ms "boxed (vec Uint8Array) + Transit"
             (fn []
               (let [m (proto/reply-msg "1" :db/export
                                        {:sqlite/bytes (vec u8)})
                     f (wb/encode-frame transit-codec m)]
                 (wb/decode-frame transit-codec (.-data f)))))
    (time-ms "two-part Transferable frame + Transit header"
             (fn []
               (let [m (proto/reply-msg "1" :db/export {:len byte-count}
                                        {:binary buf :transfer [buf]})
                     f (wb/encode-frame transit-codec m)]
                 (wb/decode-frame transit-codec (.-data f)))))))

(defn- bench-stream-concat
  []
  (println "\n[4] Streaming burst (2,000 tokens)")
  (let [toks (vec (repeat 2000 "hello "))]
    (time-ms "per-token str concat (O(N^2))"
             (fn []
               (reduce str "" toks)))
    (time-ms "JS array push + single join (pump :concat)"
             (fn []
               (let [buf #js []]
                 (doseq [tk toks] (.push buf tk))
                 (.join buf ""))))))

(defn- bench-shallow-vs-deep
  []
  (println "\n[5] Envelope decode: shallow JS adapter vs deep js->clj (2k rows)")
  (let [scores (js/Float32Array. 2000)
        raw    #js {"type" "decision-results" "reqId" "d-1" "scores" scores}
        shal   (wb/make-shallow-js-codec
                {:to-wire   identity
                 :from-wire (fn [^js r]
                              {:msg/op       :ai/decision-results
                               :msg/kind     :reply
                               :msg/reply-to (.-reqId r)
                               :msg/payload  (.-scores r)
                               :msg/done?    true})})]
    (time-ms "deep js->clj (keywordize-keys)"
             (fn []
               (dotimes [_ 200] (wb/decode-frame wb/js-object-codec raw))))
    (time-ms "shallow JS envelope adapter"
             (fn []
               (dotimes [_ 200] (wb/decode-frame shal raw))))))

(defn main
  "Entry point for Node micro-benchmarks."
  []
  (println "=== cljs-worker micro-benchmarks ===")
  (bench-ids)
  (bench-encode-codecs)
  (bench-binary (* 1024 1024) "1 MB")
  (bench-stream-concat)
  (bench-shallow-vs-deep))
