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

// Start subscribes to the Pub/Sub subscription and dispatches each message
// concurrently, bounded by the maxConcurrent semaphore.
//
// Single-tenant mode: webhookURL and webhookSecret are globally configured
// and passed in directly — no per-message DB lookup is performed.
// Re-enable the DB lookup path (see commented blocks below) when switching
// to multi-tenant operation.
func Start(
	ctx context.Context,
	client *pubsub.Client,
	// dbPool *pgxpool.Pool,  // ← re-enable for multi-tenant DB lookup
	subID string,
	maxConcurrent int,
	webhookURL string,
	internalWalletURL string,
	encryptionKey string,
	encryptPayload bool,
) error {
	sub := client.Subscription(subID)

	// Tell the Pub/Sub client how many unacknowledged messages it may hold in
	// memory at once. This must match the semaphore size — otherwise the library
	// could buffer far more messages than we can concurrently dispatch, which
	// would exhaust memory under load.
	sub.ReceiveSettings.MaxOutstandingMessages = maxConcurrent

	// Semaphore — limits concurrent in-flight HTTP dispatches to maxConcurrent.
	// A goroutine blocks here if all slots are occupied.
	sem := make(chan struct{}, maxConcurrent)

	slog.Info("starting pub/sub subscriber",
		"subscription_id", subID,
		"max_concurrent", maxConcurrent,
		"webhook_domain", webhookURL,
	)

	return sub.Receive(ctx, func(ctx context.Context, msg *pubsub.Message) {
		// Acquire semaphore slot; release when this message is done.
		sem <- struct{}{}
		defer func() { <-sem }()

		// ── 1. Deserialize Pub/Sub message ───────────────────────────────
		var event dispatcher.PaymentEvent
		if err := json.Unmarshal(msg.Data, &event); err != nil {
			slog.Error("malformed pub/sub message, dropping",
				"message_id", msg.ID,
				"error", err,
			)
			// Poisoned message — ACK to prevent infinite redelivery.
			msg.Ack()
			return
		}

		// ── 2. [MOCK] DB Pipeline: Fetch Merchant Details ────────────────────
		details, err := db.FetchMerchantDetails(ctx, event.MerchantID)
		if err != nil {
			slog.Error("failed to fetch merchant details", "txn_id", event.TxnID, "error", err)
			msg.Nack()
			return
		}

		// ── 3. [MOCK] DB Pipeline: Save Transaction (status: processing) ─────
		if err := db.SaveTransaction(ctx, event, details); err != nil {
			slog.Error("failed to save transaction", "txn_id", event.TxnID, "error", err)
			msg.Nack()
			return
		}

		// ── 4. Dispatch Webhook & Wallet Credit ───────────────────────────
		// We pass the fetched details into Dispatch so it can use them for the Wallet credit
		if err := dispatcher.Dispatch(ctx, event, details.WalletID, details.UserID, webhookURL, internalWalletURL, encryptionKey, encryptPayload); err != nil {
			// Update status to failed
			_ = db.UpdateTransactionStatus(ctx, event.TxnID, "failed")
			msg.Nack()
			return
		}

		// ── 5. [MOCK] DB Pipeline: Update Status to Completed ────────────
		_ = db.UpdateTransactionStatus(ctx, event.TxnID, "completed")

		msg.Ack()
	})
}
