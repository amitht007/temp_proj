package subscriber

import (
	"context"
	"encoding/json"
	"log/slog"

	"cloud.google.com/go/pubsub"
	// "github.com/jackc/pgx/v5/pgxpool"  // ← re-enable for multi-tenant DB lookup

	"webhook-dispatcher/db" // ← re-enabled for MOCK DB pipeline
	"webhook-dispatcher/dispatcher"
)


// Start listens for incoming Pub/Sub messages and processes them concurrently.
func Start(ctx context.Context, client *pubsub.Client, subID string, maxConcurrent int, internalWalletURL string, encryptionKey string, encryptPayload bool, walletCallbackURL string) error {
	sub := client.Subscription(subID)
	sub.ReceiveSettings.MaxOutstandingMessages = maxConcurrent

	slog.Info("Subscriber starting", "subscription", subID, "max_concurrent", maxConcurrent)

	err := sub.Receive(ctx, func(ctx context.Context, msg *pubsub.Message) {
		slog.Debug("received pubsub message", "id", msg.ID)

		// Expected payload format: {"message": {...}, "key": "..."}
		var payload struct {
			Message dispatcher.PaymentEvent `json:"message"`
			Key     string                  `json:"key"`
		}
		if err := json.Unmarshal(msg.Data, &payload); err != nil {
			slog.Error("failed to unmarshal pubsub message", "error", err, "data", string(msg.Data))
			msg.Nack() // Nack so it retries or goes to DLQ
			return
		}

		event := payload.Message

		// ── 1. Basic validation ──────────────────────────────────────────
		if event.MerchantID == "" || event.ID == "" {
			slog.Warn("invalid event format (missing merchant_id or txn_id)",
				"merchant_id", event.MerchantID,
				"txn_id", event.ID,
			)
			msg.Ack() // Ack to drop malformed messages
			return
		}

		// ── 2. [MOCK] DB Pipeline: Fetch Merchant Details ────────────────────
		details, err := db.FetchMerchantDetails(ctx, event.MerchantID)
		if err != nil {
			slog.Error("failed to fetch merchant details", "txn_id", event.ID, "error", err)
			msg.Nack()
			return
		}

		// ── 3. DB Pipeline: Save Transaction to MongoDB (status: processing) ──
		if err := db.SaveTransaction(ctx, event, details); err != nil {
			slog.Error("failed to save transaction", "txn_id", event.ID, "error", err)
			msg.Nack()
			return
		}

		// ── 4. Send request to internal wallet service ───────────────────
		// We pass the fetched details into the Wallet Credit service
		go dispatcher.FireWalletCredit(event, details.WalletID, details.UserID, internalWalletURL, walletCallbackURL)

		// ── 5. Dispatch Webhook ──────────────────────────────────────────
		if details.WebhookURL == "" {
			slog.Error("merchant webhook URL is empty, skipping dispatch", "merchant_id", event.MerchantID, "txn_id", event.ID)
			msg.Ack() // Ack to prevent looping on misconfigured merchant
			return
		}
		if err := dispatcher.DispatchWebhook(ctx, event, details.WebhookURL, encryptionKey, encryptPayload); err != nil {
			msg.Nack()
			return
		}

		// ── 6. Ack message on success ────────────────────────────────────
		msg.Ack()
	})

	return err
}
