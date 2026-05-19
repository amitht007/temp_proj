package subscriber

import (
	"context"
	"encoding/json"
	"log/slog"

	"cloud.google.com/go/pubsub"
	// "github.com/jackc/pgx/v5/pgxpool"  // ← re-enable for multi-tenant DB lookup

	// "webhook-dispatcher/db"  // ← re-enable for multi-tenant DB lookup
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

		// ── 2. [MULTI-TENANT] Resolve webhook config from DB ─────────────
		// Uncomment this block and remove the single-tenant lines below
		// when switching back to per-merchant DB lookup.
		//
		// webhookURL, webhookSecret, err := db.GetMerchantWebhook(ctx, dbPool, event.MerchantID)
		// if err != nil {
		// 	slog.Error("db error fetching merchant webhook",
		// 		"merchant_id", event.MerchantID,
		// 		"txn_id", event.TxnID,
		// 		"error", err,
		// 	)
		// 	msg.Nack()  // Transient DB error — GCP retries later.
		// 	return
		// }
		// if webhookURL == "" {
		// 	slog.Warn("no webhook configured for merchant, skipping",
		// 		"merchant_id", event.MerchantID,
		// 		"txn_id", event.TxnID,
		// 	)
		// 	msg.Ack()
		// 	return
		// }

		// ── 3. Dispatch ──────────────────────────────────────────────────
		if err := dispatcher.Dispatch(ctx, event, webhookURL, encryptionKey, encryptPayload); err != nil {
			// dispatcher.Dispatch already logged the failure with full attributes.
			msg.Nack()
			return
		}

		msg.Ack()
	})
}
