package publisher

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"cloud.google.com/go/pubsub"
)

// Client wraps a GCP Pub/Sub topic handle for publishing callback events.
type Client struct {
	topic *pubsub.Topic
}

// New creates and returns a Publisher Client for the given topic.
// Call Close() when the service shuts down.
func New(ctx context.Context, gcpProjectID string, topicID string) (*Client, error) {
	if topicID == "" {
		slog.Warn("[PUBLISHER] pubsub_publisher_topic_id is empty — publishing disabled")
		return &Client{topic: nil}, nil
	}

	psClient, err := pubsub.NewClient(ctx, gcpProjectID)
	if err != nil {
		return nil, fmt.Errorf("publisher.New: failed to create pubsub client: %w", err)
	}

	topic := psClient.Topic(topicID)
	// Tune for low-latency individual publishes (not bulk)
	topic.PublishSettings.CountThreshold = 1
	topic.PublishSettings.DelayThreshold = 10 * time.Millisecond

	slog.Info("[PUBLISHER] Pub/Sub publisher initialized", "project_id", gcpProjectID, "topic_id", topicID)
	return &Client{topic: topic}, nil
}

// Close stops the topic and flushes any pending messages.
func (c *Client) Close() {
	if c.topic != nil {
		c.topic.Stop()
	}
}

// CallbackEvent is the payload published to the output topic after every wallet callback.
// It mirrors the full transaction state so downstream consumers have everything they need.
type CallbackEvent struct {
	TxnID               string `json:"txn_id"`
	MerchantID          string `json:"merchant_id"`
	RefID               string `json:"ref_id"`
	ReferenceNo         string `json:"reference_no"`
	ConnectorCode       string `json:"connector_code"`
	PaymentHubStatus    string `json:"payment_hub_status"`
	Amount              string `json:"amount"`
	Currency            string `json:"currency"`
	WalletID            int    `json:"wallet_id"`
	UserID              string `json:"user_id"`
	WalletTransactionID string `json:"wallet_transaction_id"`
	Message             string `json:"message"`
	RRN                 string `json:"rrn"`
	CallbackStatus      string `json:"callback_status"`
	MerchantNotified    bool   `json:"merchant_notified"`
	// status at the report end... considering this to be the wallet status
	WalletStatus      string    `json:"wallet_status"`
	PayerVPA          string    `json:"payer_vpa"`
	SettlementStatus  bool      `json:"settlement_status"`
	SettlementAmountF float64   `json:"settlement_amount_f"`
	FeeF              float64   `json:"fee_f"`
	FeeGstF           float64   `json:"fee_gst_f"`
	SurchargeF        float64   `json:"surcharge_f"`
	SurchargeGstF     float64   `json:"surcharge_gst_f"`
	RefundAmountF     float64   `json:"refund_amount_f"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
	PublishedAt       string    `json:"published_at"`
}

// Publish serialises and publishes a CallbackEvent to the configured Pub/Sub topic.
// It is safe to call even when the publisher was initialised with an empty topic (no-op).
// This call is non-blocking — the result is checked asynchronously via Get().
func (c *Client) Publish(ctx context.Context, event CallbackEvent) {
	if c.topic == nil {
		slog.Warn("[PUBLISHER] Topic not configured, skipping publish", "txn_id", event.TxnID)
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
		slog.Error("[PUBLISHER] Failed to marshal callback event", "txn_id", event.TxnID, "error", err)
		return
	}
	slog.Info("[PUBLISHER] Publishing payload to Pub/Sub topic",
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
			slog.Error("[PUBLISHER] Failed to publish callback event to topic",
				"txn_id", event.TxnID,
				"wallet_status", event.WalletStatus,
				"error", err,
			)
			return
		}
		slog.Info("[PUBLISHER] Callback event published successfully",
			"txn_id", event.TxnID,
			"wallet_status", event.WalletStatus,
			"callback_status", event.CallbackStatus,
			"msg_id", msgID,
		)
	}()
}
