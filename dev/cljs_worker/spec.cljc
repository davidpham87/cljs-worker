(ns cljs-worker.spec
  "Optional Malli open-map schemas for dev validation and PBT generation.

   Kept under dev/ so production builds carry zero Malli runtime overhead."
  (:require [malli.core :as m]))

(def MsgKind
  "Valid envelope :msg/kind keywords."
  [:enum :request :stream :reply :error :event :cancel])

(def WorkerStatus
  "Worker lifecycle status keywords."
  [:enum :idle :starting :ready :error :terminated])

(def ErrorInfo
  "Open Malli schema for normalized error maps."
  [:map {:closed false}
   [:error/code :keyword]
   [:error/message {:optional true} :string]])

(def Envelope
  "Open Malli schema for unified worker envelopes."
  [:map {:closed false}
   [:msg/id {:optional true} [:maybe :string]]
   [:msg/op :keyword]
   [:msg/kind MsgKind]
   [:msg/reply-to {:optional true} [:maybe :string]]
   [:msg/payload {:optional true} :any]
   [:msg/error {:optional true} ErrorInfo]
   [:msg/done? {:optional true} :boolean]
   [:msg/binary {:optional true} :any]
   [:msg/transfer {:optional true} [:vector :any]]])

(def PendingReq
  "Open Malli schema for a pending correlated request entry."
  [:map {:closed false}
   [:req/id :string]
   [:req/op :keyword]
   [:req/has-timeout? :boolean]
   [:req/meta {:optional true} :any]])

(def WorkerState
  "Open Malli schema for pure client-side worker state."
  [:map {:closed false}
   [:worker/id {:optional true} :any]
   [:worker/status WorkerStatus]
   [:worker/ready-op :keyword]
   [:worker/id-prefix {:optional true} [:maybe :string]]
   [:worker/next-id [:int {:min 1}]]
   [:worker/pending [:map-of :string PendingReq]]
   [:worker/error {:optional true} [:maybe ErrorInfo]]
   [:worker/blob-url {:optional true} [:maybe :string]]
   [:worker/revoke-blob-on-ready? :boolean]])

(defn valid-envelope?
  "Validates msg against Envelope schema."
  [msg]
  (m/validate Envelope msg))

(defn valid-state?
  "Validates state against WorkerState schema."
  [state]
  (m/validate WorkerState state))
