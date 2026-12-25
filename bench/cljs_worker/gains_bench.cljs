(ns cljs-worker.gains-bench
  "Before-vs-after benchmark comparing legacy easy-cv/bb-web-ds-tools worker
   patterns against cljs-worker."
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
  (.now js/performance))

(defn- median
  [xs]
  (let [s (vec (sort xs))
        n (count s)]
    (nth s (quot n 2))))

(defn- measure
  [iters warmup f]
  (dotimes [_ warmup] (f))
  (let [times (mapv (fn [_]
                      (let [t0 (now-ms)]
                        (f)
                        (- (now-ms) t0)))
                    (range iters))]
    {:median (median times)
     :min    (apply min times)
     :max    (apply max times)}))

(defn- fmt-row
  [label before after extra]
  (let [speedup (if (pos? (:median after))
                  (/ (:median before) (:median after))
                  0.0)]
    (println (str "  " label))
    (println (str "    before : median=" (.toFixed (:median before) 3) " ms"
                  " (min=" (.toFixed (:min before) 3)
                  ", max=" (.toFixed (:max before) 3) ")"))
    (println (str "    after  : median=" (.toFixed (:median after) 3) " ms"
                  " (min=" (.toFixed (:min after) 3)
                  ", max=" (.toFixed (:max after) 3) ")"))
    (println (str "    gain   : " (.toFixed speedup 1) "x faster"
                  (when extra (str " | " extra))))))

(defn- bench-sqlite-export
  [byte-count label]
  (let [u8        (js/Uint8Array. byte-count)
        _         (.fill u8 42)
        buf       (.-buffer u8)
        old-bytes (atom 0)
        new-bytes (atom 0)
        before    (measure
                   5 1
                   (fn []
                     (let [m (proto/reply-msg "1" :persistence/export-sqlite
                                              {:sqlite/bytes (vec u8)})
                           f (wb/encode-frame transit-codec m)]
                       (reset! old-bytes (.-length (.-data f)))
                       (wb/decode-frame transit-codec (.-data f)))))
        after     (measure
                   20 5
                   (fn []
                     (let [m (proto/reply-msg "1" :persistence/export-sqlite
                                              {:sqlite/byte-length byte-count}
                                              {:binary buf :transfer [buf]})
                           f (wb/encode-frame transit-codec m)]
                       (reset! new-bytes (.-length (aget (.-data f) 1)))
                       (wb/decode-frame transit-codec (.-data f)))))]
    (fmt-row (str "[easy-cv] SQLite export " label)
             before after
             (str "wire header: " @old-bytes " B -> " @new-bytes " B ("
                  (.toFixed (/ @old-bytes (max 1 @new-bytes)) 0)
                  "x smaller JSON)"))))

(defn- bench-ai-stream
  []
  (let [toks   (vec (repeat 2000 "hello "))
        before (measure
                15 3
                (fn []
                  (reduce str "" toks)))
        after  (measure
                15 3
                (fn []
                  (let [buf #js []]
                    (doseq [tk toks] (.push buf tk))
                    (.join buf ""))))]
    (fmt-row "[easy-cv] AI streaming 2,000 tokens (per-token str vs :concat)"
             before after "2,000 dispatches -> 1 rAF flush")))

(defn- bench-ai-shallow-decode
  []
  (let [raw-tok #js {"type" "token" "reqId" "gen-1" "text" "world "}
        shal    (wb/make-shallow-js-codec
                 {:to-wire   clj->js
                  :from-wire (fn [^js r]
                               {:type (.-type r) :reqId (.-reqId r)
                                :text (.-text r)})})
        before  (measure
                 10 2
                 (fn []
                   (dotimes [_ 2000]
                     (wb/decode-frame wb/js-object-codec raw-tok))))
        after   (measure
                 10 2
                 (fn []
                   (dotimes [_ 2000]
                     (wb/decode-frame shal raw-tok))))]
    (fmt-row "[easy-cv] AI token decode x2,000 (js->clj vs shallow adapter)"
             before after nil)))

(defn- bench-ai-decision-decode
  []
  (let [scores (js/Float32Array. 2000)
        raw    #js {"type" "decision-results" "reqId" "d-1" "scores" scores}
        shal   (wb/make-shallow-js-codec
                {:to-wire   clj->js
                 :from-wire (fn [^js r]
                              {:type (.-type r) :reqId (.-reqId r)
                               :scores (.-scores r)})})
        before (measure
                10 2
                (fn []
                  (dotimes [_ 200]
                    (wb/decode-frame wb/js-object-codec raw))))
        after  (measure
                10 2
                (fn []
                  (dotimes [_ 200]
                    (wb/decode-frame shal raw))))]
    (fmt-row "[easy-cv] Decision decode 2k floats x200 (js->clj vs shallow)"
             before after nil)))

(defn- bench-bb-small-rpc
  []
  (let [msg    (proto/request-msg "1" :compute/solve {:n 42 :tag "ok"})
        before (measure
                10 2
                (fn []
                  (dotimes [_ 5000]
                    (let [f (wb/encode-frame transit-codec msg)]
                      (wb/decode-frame transit-codec (.-data f))))))
        after  (measure
                10 2
                (fn []
                  (dotimes [_ 5000]
                    (let [f (wb/encode-frame wb/structured-clone-codec msg)]
                      (wb/decode-frame wb/structured-clone-codec (.-data f))))))]
    (fmt-row "[bb-web-ds-tools] Small RPC x5,000 (Transit vs structured-clone)"
             before after nil)))

(defn main
  "Runs all before/after migration benchmarks."
  []
  (println "=== cljs-worker Migration Benchmark Gains (Node) ===")
  (bench-sqlite-export (* 1024 1024) "1 MB")
  (bench-sqlite-export (* 4 1024 1024) "4 MB")
  (bench-ai-stream)
  (bench-ai-shallow-decode)
  (bench-ai-decision-decode)
  (bench-bb-small-rpc))
