package controllers

import (
    "context"
    json "github.com/goccy/go-json"
    "fmt"
    "io"
    "log/slog"
    "net/http"
    "time"

    "cloud.google.com/go/pubsub"

    "webhook-dispatcher/db"
)

// PublisherClient wraps a GCP Pub/Sub topic handle for publishing callback events.
type PublisherClient struct {
    topic *pubsub.Topic
}

// NewPublisher creates and returns a Publisher Client for the given topic.
// Call Close() when the service shuts down.
func NewPublisher(ctx context.Context, gcpProjectID string, topicID string) (*PublisherClient, error) {
    if topicID == "" {
        slog.Warn("[PUBLISHER 🚀] pubsub_publisher_topic_id is empty — publishing disabled")
        return &PublisherClient{topic: nil}, nil
    }

    psClient, err := pubsub.NewClient(ctx, gcpProjectID)
    if err != nil {
        return nil, fmt.Errorf("NewPublisher: failed to create pubsub client: %w", err)
    }

    topic := psClient.Topic(topicID)
    // Tune for low-latency individual publishes (not bulk)
    topic.PublishSettings.CountThreshold = 1
    topic.PublishSettings.DelayThreshold = 10 * time.Millisecond

    slog.Info("[PUBLISHER 🚀] Pub/Sub publisher initialized", "project_id", gcpProjectID, "topic_id", topicID)
    return &PublisherClient{topic: topic}, nil
}

// Close stops the topic and flushes any pending messages.
func (c *PublisherClient) Close() {
    if c.topic != nil {
        c.topic.Stop()
    }
}

// CallbackEvent is the payload published to the output topic after every wallet callback.
// It mirrors the full transaction state so downstream consumers have everything they need.
type CallbackEvent struct {
    TxnID               string `json:"id"`
    MerchantID          string `json:"merchant_id"`
    RefID               string `json:"ref_id"`
    ReferenceNo         string `json:"reference_no"`
    ConnectorCode       string `json:"connector_code"`
    Amount              string `json:"amount"`
    Currency            string `json:"currency"`
    WalletID            int    `json:"wallet_id"`
    UserID              string `json:"user_id"`
    WalletTransactionID string `json:"wallet_transaction_id"`
    Message             string `json:"message"`
    RRN                 string    `json:"rrn"`
    PaymentHubStatus    string    `json:"status"`
    WalletStatus        string    `json:"wallet_status"`
    PayerVPA          string    `json:"payer_vpa"`
    SettlementStatus  bool      `json:"settlement_status"`
    SettlementAmountF float64   `json:"settlement_amount_fee"`
    FeeF              float64   `json:"fee_f"`
    FeeGstF           float64   `json:"fee_gst_f"`
    SurchargeF        float64   `json:"surcharge_f"`
    SurchargeGstF     float64   `json:"surcharge_gst_f"`
    RefundAmountF     float64   `json:"refund_amount_f"`
    CreatedAt         time.Time `json:"created_at"`
    UpdatedAt         time.Time `json:"updated_at"`
    PublishedAt       string    `json:"published_at"`
} // @name CallbackEvent

// Publish serialises and publishes a CallbackEvent to the configured Pub/Sub topic.
// It is safe to call even when the publisher was initialised with an empty topic (no-op).
// This call is non-blocking — the result is checked asynchronously via Get().
func (c *PublisherClient) Publish(ctx context.Context, event CallbackEvent) {
    if c.topic == nil {
        slog.Warn("[PUBLISHER 🚀] Topic not configured, skipping publish", "txn_id", event.TxnID)
        return
    }

    event.PublishedAt = time.Now().UTC().Format(time.RFC3339Nano)

    wrapper := struct {
        Message CallbackEvent `json:"message"`
        Key     string        `json:"key"`
    }{
        Message: event,
        Key:     "payments_v2",
    }

    data, err := json.Marshal(wrapper)
    if err != nil {
        slog.Error("[PUBLISHER 🚀] Failed to marshal callback event", "txn_id", event.TxnID, "error", err)
        return
    }
    slog.Info("[PUBLISHER 🚀] Publishing payload to Pub/Sub topic",
        "txn_id", event.TxnID,
        "payload", string(data),
    )

    result := c.topic.Publish(context.Background(), &pubsub.Message{
        Data: data,
        Attributes: map[string]string{
            "source":     "webhook-dispatcher",
            "event_type": "payment.wallet_callback",
        },
    })

    // Check result asynchronously — don't block the callback response
    go func() {
        getCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
        defer cancel()
        msgID, err := result.Get(getCtx)
        if err != nil {
            slog.Error("[PUBLISHER 🚀] Failed to publish callback event to topic",
                "txn_id", event.TxnID,
                "wallet_status", event.WalletStatus,
                "error", err,
            )
            return
        }
        slog.Info("[PUBLISHER 🚀] Callback event published successfully",
            "txn_id", event.TxnID,
            "wallet_status", event.WalletStatus,
            "msg_id", msgID,
        )
    }()
}

// HealthCheck godoc
//    @Summary        Liveness probe
//    @Description    Returns 200 OK when the service is healthy. Used by Kubernetes liveness/readiness probes.
//    @Tags            Health
//    @Produce        json
//    @Success        200    {object}    map[string]string    "ok"
//    @Router            /mpurse/webhook-dispatcher/api/health [get]
func HealthCheck() http.HandlerFunc {
    return func(w http.ResponseWriter, r *http.Request) {
        w.Header().Set("Content-Type", "application/json")
        w.WriteHeader(http.StatusOK)
        _, _ = w.Write([]byte(`{"status":"ok"}`))
    }
}

// HandleCallback godoc
//    @Summary        Wallet service async callback
//    @Description    Receives the async wallet credit result from the internal wallet service. Updates the Redis transaction record and publishes the final event to Pub/Sub.
//    @Tags            Callbacks
//    @Accept            json
//    @Produce        json
//    @Param            payload    body        db.WalletCallbackPayload    true    "Wallet callback payload"
//    @Success        200        {object}    map[string]string            "callback processed successfully"
//    @Failure        400        {string}    string                        "Bad Request"
//    @Failure        404        {string}    string                        "Transaction Not Found"
//    @Failure        500        {string}    string                        "Internal Server Error"
//    @Router            /mpurse/webhook-dispatcher/api/callback [post]
func HandleCallback(pub *PublisherClient) http.HandlerFunc {
    return func(w http.ResponseWriter, r *http.Request) {
        slog.Info("[CALLBACK API 🔔] Received incoming request", "method", r.Method, "url", r.URL.String())

        // Read raw body for logging
        rawBody, err := io.ReadAll(r.Body)
        if err != nil {
            slog.Error("[CALLBACK API 🔔] Failed to read request body", "error", err)
            http.Error(w, "Bad Request", http.StatusBadRequest)
            return
        }
        slog.Info("[CALLBACK API 🔔] Raw payload received", "body", string(rawBody))

        var payload db.WalletCallbackPayload
        if err := json.Unmarshal(rawBody, &payload); err != nil {
            slog.Error("[CALLBACK API 🔔] JSON decode failed", "error", err, "body", string(rawBody))
            http.Error(w, "Bad Request", http.StatusBadRequest)
            return
        }

        if payload.TxnID == "" || payload.WalletStatus == "" {
            http.Error(w, "Missing txnid or walletStatus", http.StatusBadRequest)
            return
        }

        record, err := db.UpdateWalletCallback(r.Context(), payload)
        if err != nil {
            slog.Error("[STEP 4.1] failed to process wallet callback", "step", "4.1", "txn_id", payload.TxnID, "error", err)
            http.Error(w, "Internal Server Error", http.StatusInternalServerError)
            return
        }

        if record == nil {
            // [DB 💾] Not found in Redis
            http.Error(w, "Transaction Not Found", http.StatusNotFound)
            return
        }

        // ── Categorize wallet status code and set a meaningful message for the Pub/Sub payload ──
        // This message will be published to payments_v2 so downstream consumers have a clear description.
        var walletStatusMessage string
        switch payload.WalletStatusCode {

        // ── SUCCESS CASES ──
        case 0:
            // "Successfully debited" | "Successfully credited"
            // Terminal success — wallet operation completed.
            slog.Info("[CALLBACK API 🔔] [CODE 0] Wallet operation successful.",
                "txn_id", payload.TxnID, "status", payload.WalletStatus, "desc", payload.WalletStatusDesc)
            walletStatusMessage = payload.WalletStatusDesc // e.g. "Successfully credited"

        // ── FAILURE CASES ──
        case 1:
            // "Wallet ID is not active" | "API Wallet ID is not active" | "Wallet ID/API Wallet ID is not active"
            slog.Warn("[CALLBACK API 🔔] [CODE 1] Wallet/API Wallet is not active.",
                "txn_id", payload.TxnID, "desc", payload.WalletStatusDesc)
            walletStatusMessage = payload.WalletStatusDesc

        case 2:
            // "Wallet ID is not available" | "API wallet ID is not available"
            slog.Warn("[CALLBACK API 🔔] [CODE 2] Wallet/API Wallet ID not found in DB.",
                "txn_id", payload.TxnID, "desc", payload.WalletStatusDesc)
            walletStatusMessage = payload.WalletStatusDesc

        case 3:
            // "API minimum balance not available" | "Minimum Balance not available of user"
            slog.Warn("[CALLBACK API 🔔] [CODE 3] Minimum balance not available.",
                "txn_id", payload.TxnID, "desc", payload.WalletStatusDesc)
            walletStatusMessage = payload.WalletStatusDesc

        case 4:
            // "Balance not available of user" | "API balance not available"
            slog.Warn("[CALLBACK API 🔔] [CODE 4] Balance not available for wallet.",
                "txn_id", payload.TxnID, "desc", payload.WalletStatusDesc)
            walletStatusMessage = payload.WalletStatusDesc

        case 5:
            // "Maximum Balance Limit exceeded of API user" | "Maximum Balance Limit exceeded of user"
            slog.Warn("[CALLBACK API 🔔] [CODE 5] Maximum balance limit exceeded.",
                "txn_id", payload.TxnID, "desc", payload.WalletStatusDesc)
            walletStatusMessage = payload.WalletStatusDesc

        case 6:
            // "Default database operation error"
            // DB exception on the wallet side.
            slog.Warn("[CALLBACK API 🔔] [CODE 6] Wallet API default DB operation error.",
                "txn_id", payload.TxnID, "desc", payload.WalletStatusDesc)
            walletStatusMessage = payload.WalletStatusDesc

        case 7:
            // "Error occurred if exception happens in database operation"
            // Generic DB exception on the wallet side.
            slog.Warn("[CALLBACK API 🔔] [CODE 7] Wallet API DB operation exception.",
                "txn_id", payload.TxnID, "desc", payload.WalletStatusDesc)
            walletStatusMessage = payload.WalletStatusDesc

        case 12:
            // "Userid/Apiuserid mismatch in wallet/wallet_api"
            slog.Warn("[CALLBACK API 🔔] [CODE 12] UserID mismatch between request and wallet record.",
                "txn_id", payload.TxnID, "desc", payload.WalletStatusDesc)
            walletStatusMessage = payload.WalletStatusDesc

        default:
            // Unknown/undocumented status code — log and use the raw desc from wallet.
            slog.Warn("[CALLBACK API 🔔] [UNKNOWN CODE] Unrecognized wallet status code. Using raw desc.",
                "txn_id", payload.TxnID, "code", payload.WalletStatusCode, "desc", payload.WalletStatusDesc)
            walletStatusMessage = payload.WalletStatusDesc
        }

        // ── ALWAYS publish to Pub/Sub topic after every callback (success or failure) ──
        // walletStatusMessage is set above from the switch case and carries the exact description.
        pub.Publish(r.Context(), CallbackEvent{
            TxnID:               record.TxnID,
            MerchantID:          record.MerchantID,
            RefID:               record.RefID,
            ReferenceNo:         record.ReferenceNo,
            ConnectorCode:       record.ConnectorCode,
            Amount:              record.Amount,
            Currency:            record.Currency,
            WalletID:            record.WalletID,
            UserID:              record.UserID,
            WalletTransactionID: record.WalletTransactionID,
            Message:             walletStatusMessage, // ← comes from switch case above
            RRN:                 record.RRN,
            PaymentHubStatus:    record.PaymentHubStatus,
            WalletStatus:        payload.WalletStatus,
            PayerVPA:            record.PayerVPA,
            SettlementStatus:    record.SettlementStatus,
            SettlementAmountF:   record.SettlementAmountF,
            FeeF:                record.FeeF,
            FeeGstF:             record.FeeGstF,
            SurchargeF:          record.SurchargeF,
            SurchargeGstF:       record.SurchargeGstF,
            RefundAmountF:       record.RefundAmountF,
            CreatedAt:           record.CreatedAt,
            UpdatedAt:           record.UpdatedAt,
        })

        // ── Final Step: Return success to Wallet ──
        w.Header().Set("Content-Type", "application/json")
        w.WriteHeader(http.StatusOK)
        _, _ = w.Write([]byte(`{"message":"callback processed successfully"}`))
    }
}
