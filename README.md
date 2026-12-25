# cljs-worker

Decomplected Web Worker protocol, thin browser shell, worker-side server,
opt-in `core.async` channels, and multi-worker Re-frame effects for
ClojureScript.

- Optimization guide (GitHub Pages):
  https://davidpham87.github.io/cljs-worker/

## Architecture

```text
+------------------------------------------------------------------------------+
| Consumer Apps (bb-web-ds-tools, easy-cv, cljs-components)                    |
|   Injected codecs (Transit / EDN / shallow JS) | :ops maps | Domain effects  |
+------------------+----------------------------------+------------------------+
                   |                                  |
                   v                                  v
+----------------------------------+  +----------------------------------------+
| Opt-in Adapters                  |  | Worker Entry: cljs-worker.server       |
|   cljs-worker.async (core.async) |  |   serve-worker! :ops, :init gate,      |
|   cljs-worker.rf    (re-frame)   |  |   bounded queue, cooperative cancel    |
+------------------+---------------+  +-------------------+--------------------+
                   |                                      |
                   v                                      v
+------------------------------------------------------------------------------+
| Thin Browser Shell: cljs-worker.browser (.cljs)                              |
|   resolve-asset-url | Blob URL lifecycle | {:type "module"}                  |
|   Two-part zero-copy Transferable framing | rAF / ms stream coalescing pump  |
+--------------------------------------+---------------------------------------+
                                       |
                                       v
+------------------------------------------------------------------------------+
| Pure Protocol Core: cljs-worker.protocol (.cljc)                             |
|   Open :msg/* envelopes | Bounded FIFO queue | Pure state machine            |
|   ZERO DOM, Re-frame, core.async, Transit, or Malli dependencies             |
+------------------------------------------------------------------------------+
```

## Key Design Decisions

- **Codec-agnostic**: Defaults to `structured-clone-codec` (zero overhead).
  Consumers pass `{:encode fn :decode fn}` (e.g., reused Transit
  reader/writer) or use `make-shallow-js-codec` to adapt legacy JS workers
  without deep `js->clj`.
- **Zero-copy Transferables with any codec**: When `:msg/binary` and
  `:msg/transfer` are set, frames split into:
  ```text
  Standard frame:  codec.encode(envelope)
  Binary frame:    ["__cw_t__", codec.encode(header), binary] + transfer
  ```
- **One model for push, 1-shot RPC, and streaming**: Non-terminal `:stream`
  frames keep the request pending; any terminal frame (`:reply`, `:error`,
  `:cancel`, `:worker/timeout`, `:worker/terminated`, `:worker/error`) settles
  once and clears its timer.
- **No `random-uuid` or timer churn by default**: Monotonic per-worker IDs;
  `setTimeout` is allocated only when `:timeout-ms` is positive.
- **Zero Malli overhead at runtime**: Open-map Malli schemas live in
  `dev/cljs_worker/spec.cljc` for dev validation and PBT only.
- **Frame-coalescing stream pump**: Pass `:coalesce {:mode :raf :strategy
  :concat}` (or `:batch` / `:latest`) on `send!` to coalesce high-frequency
  LLM token or progress bursts into at most one callback per frame.
- **`core.async` preserved in `cljs-worker.async`**: `request-chan!`,
  `stream-chan!`, and `spawn-worker-chan!` wrap the callback handle cleanly
  without pulling `core.async` into pure worker bundles.

## Quickstart

### Client (Callback Handle)

```clojure
(require '[cljs-worker.browser :as wb])

(def h
  (wb/spawn-worker!
   {:worker/id     :compute
    :worker/source {:source/type :url :source/url "js/compute-worker.js"}
    :worker/codec  transit-codec
    :worker/on-event #(js/console.log "event" %)}))

(wb/send! h {:op         :compute/solve
             :payload    {:facts facts}
             :timeout-ms 10000
             :on-stream  #(append-chunk! %)
             :on-success #(handle-reply! %)
             :on-error   #(handle-error! %)
             :coalesce   {:mode :raf :strategy :concat}})
```

### Client (`core.async`)

```clojure
(require '[cljs-worker.async :as wa]
         '[clojure.core.async :as a])

(def r-ch (wa/request-chan! h {:op :compute/solve :payload {:n 42}}))
(a/go (println (a/<! r-ch)))
```

### Client (`re-frame`)

```clojure
(require '[cljs-worker.rf :as wrf])

;; Live handles stay in a private registry; app-db holds only status data
;; under [:cljs-worker/state :persistence].
{:cljs-worker/start
 {:worker/id     :persistence
  :worker/source {:source/type :url :source/url "js/persistence-worker.js"}
  :worker/codec  transit-codec
  :on-ready      [::persistence-ready]}}

{:cljs-worker/send
 {:worker/id  :persistence
  :op         :persistence/export-sqlite
  :payload    {}
  :on-success [::sqlite-exported]
  :on-error   [::persistence-error]}}
```

### Worker Entry (`serve-worker!`)

```clojure
(require '[cljs-worker.server :as ws])

(defn ^:export init []
  (ws/serve-worker!
   {:codec          transit-codec
    :ready-op       :persistence/ready
    :init           open-sqlite-promise
    :init-queue-max 64
    :init-overflow  :reject
    :ops {:persistence/export-sqlite
          (fn [_ _ctx]
            (let [u8 (export-bytes!)]
              (ws/with-transfer {:len (.-byteLength u8)}
                                (.-buffer u8)
                                [(.-buffer u8)])))}}))
```

### Shallow JS Codec Adapter (Legacy JS Workers)

```clojure
(def ai-codec
  (wb/make-shallow-js-codec
   {:to-wire   (fn [m]
                 #js {"type"  (name (:msg/op m))
                      "reqId" (:msg/id m)})
    :from-wire (fn [^js r]
                 {:msg/op       (keyword "ai" (.-type r))
                  :msg/kind     (if (= "token" (.-type r)) :stream :reply)
                  :msg/reply-to (.-reqId r)
                  :msg/payload  (.-scores r) ;; kept opaque, zero deep js->clj
                  :msg/done?    (not= "token" (.-type r))})}))
```

## Scripts

```bash
npm run test:cljc     # JVM clojure.test + test.check PBT + Malli specs
npm run test:node     # shadow-cljs :node-test (mock Worker/scope pairs)
npm run test:browser  # shadow-cljs :browser-test (Playwright real Workers)
npm run bench         # Node micro-benchmarks
```
