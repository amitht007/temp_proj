package subscriber

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	"cloud.google.com/go/pubsub"

	"webhook-dispatcher/db"
	"webhook-dispatcher/dispatcher"
)

// Start listens for incoming Pub/Sub messages and processes them concurrently.
func Start(ctx context.Context, client *pubsub.Client, subID string, maxConcurrent int, internalWalletURL string, encryptionKey string, encryptPayload bool, walletCallbackURL string) error {
	sub := client.Subscription(subID)
	sub.ReceiveSettings.MaxOutstandingMessages = maxConcurrent

	slog.Info("Subscriber starting", "subscription", subID, "max_concurrent", maxConcurrent)

	err := sub.Receive(ctx, func(ctx context.Context, msg *pubsub.Message) {
		// ── [LOG] Raw Pub/Sub message ─────────────────────────────────────
		slog.Info("[PUBSUB] Raw message received",
			"msg_id", msg.ID,
			"publish_time", msg.PublishTime,
			"raw_data", string(msg.Data),
		)

		// Expected payload format: {"message": {...}, "key": "..."}
		var payload struct {
			Message dispatcher.PaymentEvent `json:"message"`
			Key     string                  `json:"key"`
		}
		if err := json.Unmarshal(msg.Data, &payload); err != nil {
			slog.Error("[PUBSUB] Failed to unmarshal message", "error", err, "raw_data", string(msg.Data))
			msg.Nack()
			return
		}

		event := payload.Message

		// ── [LOG] Parsed event ────────────────────────────────────────────
		slog.Info("[PUBSUB] Parsed payment event",
			"txn_id", event.ID,
			"merchant_id", event.MerchantID,
			"amount", string(event.Amount),
			"currency", event.Currency,
			"status", event.Status,
			"ref_id", event.RefID,
			"reference_no", dispatcher.SafeString(event.ReferenceNo),
			"connector_code", event.ConnectorCode,
		)

		// ── 1. Basic validation & Status Filter ─────────────────────────────
		if event.MerchantID == "" || event.ID == "" {
			slog.Warn("[PUBSUB] Invalid event: missing merchant_id or txn_id",
				"merchant_id", event.MerchantID,
				"txn_id", event.ID,
			)
			msg.Ack()
			return
		}

		if strings.ToLower(event.Status) != "success" {
			slog.Info("[PUBSUB] Skipping event: status is not success", "txn_id", event.ID, "status", event.Status)
			msg.Ack()
			return
		}

		// ── 2. Fetch Merchant Details ─────────────────────────────────────
		slog.Info("[PIPELINE] Fetching merchant details from onboarding DB", "merchant_id", event.MerchantID)
		details, err := db.FetchMerchantDetails(ctx, event.MerchantID)
		if err != nil {
			slog.Error("[PIPELINE] Failed to fetch merchant details", "txn_id", event.ID, "merchant_id", event.MerchantID, "error", err)
			msg.Nack()
			return
		}
		slog.Info("[PIPELINE] Merchant details fetched",
			"merchant_id", event.MerchantID,
			"wallet_id", details.WalletID,
			"user_id", details.UserID,
			"webhook_url", details.WebhookURL,
		)

		// ── 3. Save Transaction to MongoDB (status: processing) ───────────
		slog.Info("[PIPELINE] Saving transaction to MongoDB", "txn_id", event.ID)
		isNew, err := db.SaveTransaction(ctx, event, details)
		if err != nil {
			slog.Error("[PIPELINE] Failed to save transaction", "txn_id", event.ID, "error", err)
			msg.Nack()
			return
		}
		
		// ── 4. Fire Wallet Credit (async) ONLY if this is a new message ───
		if isNew {
			slog.Info("[PIPELINE] Firing wallet credit request (async)",
				"txn_id", event.ID,
				"wallet_id", details.WalletID,
				"user_id", details.UserID,
				"internal_wallet_url", internalWalletURL,
				"callback_url", walletCallbackURL,
			)
			go dispatcher.FireWalletCredit(event, details.WalletID, details.UserID, internalWalletURL, walletCallbackURL)
		} else {
			slog.Info("[PIPELINE] Skipping wallet credit, transaction already exists (Idempotent replay)", "txn_id", event.ID)
		}

		// ── 5. Dispatch Webhook ───────────────────────────────────────────
		if details.WebhookURL == "" {
			slog.Error("[PIPELINE] Merchant webhook URL is empty, skipping dispatch",
				"merchant_id", event.MerchantID,
				"txn_id", event.ID,
			)
			msg.Ack()
			return
		}

		slog.Info("[PIPELINE] Dispatching webhook",
			"txn_id", event.ID,
			"merchant_id", event.MerchantID,
			"webhook_url", details.WebhookURL,
			"encrypt_payload", encryptPayload,
		)

		if err := dispatcher.DispatchWebhook(ctx, event, details.WebhookURL, encryptionKey, encryptPayload); err != nil {
			slog.Error("[PIPELINE] Webhook dispatch failed", "txn_id", event.ID, "webhook_url", details.WebhookURL, "error", err)
			msg.Nack()
			return
		}

		slog.Info("[PIPELINE] Webhook dispatched successfully, acking message", "txn_id", event.ID)
		msg.Ack()
	})

	return err
}
