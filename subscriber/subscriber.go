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

		// ── Parse the envelope ────────────────────────────────────────────
		var payload struct {
			Message dispatcher.PaymentEvent `json:"message"`
			Key     string                  `json:"key"`
		}
		if err := json.Unmarshal(msg.Data, &payload); err != nil {
			slog.Error("[STEP 1] Failed to unmarshal Pub/Sub message",
				"step", 1,
				"error", err,
				"raw_data", string(msg.Data),
			)
			msg.Nack()
			return
		}

		event := payload.Message

		// ── STEP 1: Basic validation + status filter ──────────────────────
		if event.MerchantID == "" || event.ID == "" {
			slog.Warn("[STEP 1] Invalid event: missing merchant_id or txn_id",
				"step", 1,
				"merchant_id", event.MerchantID,
				"txn_id", event.ID,
			)
			msg.Ack()
			return
		}

		if strings.ToLower(event.Status) != "success" {
			// Silently ACK non-success events — nothing to do
			msg.Ack()
			return
		}

		// ── Log raw message ONLY for success events ───────────────────────
		slog.Info("[STEP 1] Success event received from Pub/Sub",
			"step", 1,
			"txn_id", event.ID,
			"msg_id", msg.ID,
			"publish_time", msg.PublishTime,
			"merchant_id", event.MerchantID,
			"status", event.Status,
			"amount", string(event.Amount),
			"currency", event.Currency,
			"ref_id", event.RefID,
			"rrn", dispatcher.SafeString(event.RRN),
			"reference_no", dispatcher.SafeString(event.ReferenceNo),
			"user_id", string(event.UserID),
			"wallet_id_from_event", string(event.WalletID),
			"wallet_transaction_id_from_event", string(event.WalletTransactionID),
			"connector_code", event.ConnectorCode,
			"raw_data", string(msg.Data),
		)

		// ── STEP 2: Query merchants collection for walletId + webhook_url ─
		slog.Info("[STEP 2] Fetching merchant details from onboarding DB",
			"step", 2,
			"txn_id", event.ID,
			"merchant_id", event.MerchantID,
		)
		details, err := db.FetchMerchantDetails(ctx, event.MerchantID)
		if err != nil {
			slog.Error("[STEP 2] Failed to fetch merchant details",
				"step", 2,
				"txn_id", event.ID,
				"merchant_id", event.MerchantID,
				"error", err,
			)
			msg.Nack()
			return
		}

		// ── STEP 3: Idempotency check + Save to MongoDB ───────────────────
		slog.Info("[STEP 3] Saving transaction to MongoDB",
			"step", 3,
			"txn_id", event.ID,
		)
		isNew, err := db.SaveTransaction(ctx, event, details)
		if err != nil {
			slog.Error("[STEP 3] Failed to save transaction to MongoDB",
				"step", 3,
				"txn_id", event.ID,
				"error", err,
			)
			msg.Nack()
			return
		}

		// ── If record exists, check whether we should retry or skip ───────
		if !isNew {
			existing, fetchErr := db.GetTransaction(ctx, event.ID)
			if fetchErr != nil {
				slog.Error("[STEP 3] Failed to fetch existing transaction for idempotency check",
					"step", 3,
					"txn_id", event.ID,
					"error", fetchErr,
				)
				msg.Nack()
				return
			}
			if existing != nil && existing.CallbackStatus == "200" && existing.MerchantNotified == true {
				slog.Info("[STEP 3] Transaction fully processed (callback=200, notified=true). ACKing.",
					"step", 3,
					"txn_id", event.ID,
				)
				msg.Ack()
				return
			}
			slog.Info("[STEP 3] Transaction exists but not fully done — retrying wallet credit",
				"step", 3,
				"txn_id", event.ID,
				"callback_status", func() string {
					if existing != nil {
						return existing.CallbackStatus
					}
					return "unknown"
				}(),
				"merchant_notified", func() bool {
					if existing != nil {
						return existing.MerchantNotified
					}
					return false
				}(),
			)
		} else {
			// First time: log the raw message with is_first=1
			slog.Info("[STEP 3] First time seeing this transaction",
				"step", 3,
				"txn_id", event.ID,
				"is_first", 1,
			)
		}

		// ── STEP 4: Fire wallet credit (async) ────────────────────────────
		// walletId → from merchants DB (details.WalletID)
		// userid   → from Pub/Sub event directly (string(event.UserID))
		userIDFromEvent := string(event.UserID)
		curlPreview := "curl -X POST '" + internalWalletURL + "' (walletId=" +
			strings.TrimSpace(fmt.SprintWalletID(details.WalletID)) + " userid=" + userIDFromEvent + ")"
		slog.Info("[STEP 4] Firing wallet credit request",
			"step", 4,
			"txn_id", event.ID,
			"wallet_id_from_db", details.WalletID,
			"user_id_from_event", userIDFromEvent,
			"internal_wallet_url", internalWalletURL,
			"callback_url", walletCallbackURL,
			"preview", curlPreview,
		)
		go dispatcher.FireWalletCredit(event, details.WalletID, userIDFromEvent, internalWalletURL, walletCallbackURL)

		// ACK now — callback handler (step 4.1 → 5) takes care of the rest asynchronously
		slog.Info("[STEP 4] Pub/Sub message ACKed after firing wallet credit",
			"step", 4,
			"txn_id", event.ID,
		)
		msg.Ack()
	})

	return err
}
