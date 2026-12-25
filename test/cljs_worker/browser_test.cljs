(ns cljs-worker.browser-test
  "Real browser Web Worker tests run via :browser-test + Playwright."
  (:require [cljs-worker.browser :as wb]
            [cljs-worker.async :as wa]
            [clojure.core.async :as a]
            [clojure.test :refer [async deftest is testing]]))

(def ^:private classic-blob-worker
  (str "self.postMessage({':msg/op': 'ready'});\n"
       "self.addEventListener('message', (e) => {\n"
       "  const m = e.data || {};\n"
       "  if (m.type === 'ping') {\n"
       "    self.postMessage({ type: 'reply', id: m.id, val: m.val * 2 });\n"
       "  } else if (m.type === 'buf') {\n"
       "    const u8 = new Uint8Array(m.buf);\n"
       "    u8[0] = u8[0] + 1;\n"
       "    self.postMessage({ type: 'reply', id: m.id, buf: m.buf }, [m.buf]);\n"
       "  }\n"
       "});\n"))

(def ^:private esm-blob-worker
  (str "const tag = 'esm-ok';\n"
       "self.postMessage({ type: 'ready', tag });\n"
       "self.addEventListener('message', (e) => {\n"
       "  const m = e.data || {};\n"
       "  if (m.type === 'echo') {\n"
       "    self.postMessage({ type: 'reply', id: m.id, tag, val: m.val });\n"
       "  }\n"
       "});\n"))

(def ^:private shallow-worker-codec
  (wb/make-shallow-js-codec
   {:to-wire   (fn [m]
                 (let [p (:msg/payload m)]
                   (if (and (map? p) (contains? p :buf))
                     #js {"type" "buf" "id" (:msg/id m) "buf" (:buf p)}
                     #js {"type" (name (:msg/op m))
                          "id"   (:msg/id m)
                          "val"  (get p :val)})))
    :from-wire (fn [^js r]
                 (let [t (.-type r)]
                   (if (= t "reply")
                     {:msg/op       :reply
                      :msg/kind     :reply
                      :msg/reply-to (.-id r)
                      :msg/payload  (if (.-buf r) (.-buf r) (.-val r))
                      :msg/done?    true}
                     {:msg/op      :worker/ready
                      :msg/kind    :event
                      :msg/payload (.-tag r)})))}))

(deftest real-classic-blob-and-transferable-detachment
  (when (exists? js/Worker)
    (testing "Blob URL worker executes RPC and transfers ArrayBuffer zero-copy"
      (async done
        (let [h   (wb/spawn-worker!
                   {:worker/id     :real-classic
                    :worker/codec  shallow-worker-codec
                    :worker/source {:source/type :blob
                                    :source/code classic-blob-worker}})
              u8  (js/Uint8Array. #js [41 2 3 4])
              buf (.-buffer u8)
              r1  (wa/request-chan! h {:op :ping :payload {:val 21}})
              r2  (wa/request-chan! h {:op :buf :payload {:buf buf}
                                       :transfer [buf]})]
          (a/go
            (let [m1 (a/<! r1)
                  m2 (a/<! r2)]
              (is (= 42 (:msg/payload m1)))
              (is (zero? (.-byteLength buf)))
              (is (= 42 (aget (js/Uint8Array. (:msg/payload m2)) 0)))
              (wb/terminate! h)
              (is (= :terminated (wb/status h)))
              (done))))))))

(deftest real-esm-blob-worker-test
  (when (exists? js/Worker)
    (testing "ES module Blob worker boots with {:type module} and replies"
      (async done
        (let [h  (wb/spawn-worker!
                  {:worker/id      :real-esm
                   :worker/module? true
                   :worker/codec   shallow-worker-codec
                   :worker/source  {:source/type :blob
                                    :source/code esm-blob-worker}})
              ch (wa/request-chan! h {:op :echo :payload {:val "hi"}})]
          (a/go
            (let [res (a/<! ch)]
              (is (= "hi" (:msg/payload res)))
              (wb/terminate! h)
              (done))))))))
