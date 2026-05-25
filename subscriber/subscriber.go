package subscriber

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"cloud.google.com/go/pubsub"

	"webhook-dispatcher/db"
	"webhook-dispatcher/dispatcher"
)

// StartWalletSub listens for incoming Pub/Sub messages and fires the wallet credit API synchronously.
func StartWalletSub(ctx context.Context, client *pubsub.Client, subID string, maxConcurrent int, internalWalletURL, walletCallbackURL, feeMgmtURL string) error {
	sub := client.Subscription(subID)
	sub.ReceiveSettings.MaxOutstandingMessages = maxConcurrent

	slog.Info("[WALLET SUB] Subscriber starting", "subscription", subID, "max_concurrent", maxConcurrent)

	err := sub.Receive(ctx, func(ctx context.Context, msg *pubsub.Message) {
		var payload struct {
			Message dispatcher.PaymentEvent `json:"message"`
			Key     string                  `json:"key"`
		}
		if err := json.Unmarshal(msg.Data, &payload); err != nil {
			slog.Error("[WALLET SUB] Failed to unmarshal Pub/Sub message", "error", err)
			msg.Nack()
			return
		}

		event := payload.Message

		if event.MerchantID == "" || event.ID == "" {
			slog.Warn("[WALLET SUB] Invalid event: missing merchant_id or txn_id", "merchant_id", event.MerchantID, "txn_id", event.ID)
			msg.Ack()
			return
		}

		s := strings.ToLower(event.Status)
		if s != "success" && s != "failure" && s != "failed" {
			msg.Ack()
			return
		}

		slog.Info("[WALLET SUB] Processing event",
			"txn_id", event.ID,
			"merchant_id", event.MerchantID,
			"status", event.Status,
			"raw_payload", string(msg.Data),
		)

		dbCtx, dbCancel := context.WithTimeout(ctx, 10*time.Second)
		defer dbCancel()

		details, err := db.FetchMerchantDetails(dbCtx, event.MerchantID)
		if err != nil {
			slog.Error("[WALLET SUB] Failed to fetch merchant details", "txn_id", event.ID, "error", err)
			msg.Nack()
			return
		}

		isNew, err := db.SaveTransaction(dbCtx, event, details)
		if err != nil {
			slog.Error("[WALLET SUB] Failed to save transaction", "txn_id", event.ID, "error", err)
			msg.Nack()
			return
		}

		if !isNew {
			existing, fetchErr := db.GetTransaction(ctx, event.ID)
			if fetchErr != nil {
				msg.Nack()
				return
			}
			if existing != nil && existing.CallbackStatus == "200" {
				slog.Info("[WALLET SUB] Transaction fully processed by wallet. ACKing.", "txn_id", event.ID)
				msg.Ack()
				return
			}
		}

		slog.Info("[WALLET SUB] Firing wallet credit request",
			"txn_id", event.ID,
			"wallet_id", details.WalletID,
			"user_id", details.UserID,
		)

		var originalAmt float64
		fmt.Sscanf(string(event.Amount), "%f", &originalAmt)

		feeCtx, feeCancel := context.WithTimeout(ctx, 10*time.Second)
		finalAmount, err := dispatcher.ApplyFee(feeCtx, feeMgmtURL, originalAmt, event.MerchantID, event.ID, event.ConnectorCode)
		feeCancel()
		if err != nil {
			slog.Error("[WALLET SUB] Fee calculation failed, NACKing for retry", "txn_id", event.ID, "error", err)
			msg.Nack()
			return
		}

		if err := dispatcher.FireWalletCredit(ctx, event, finalAmount, details.WalletID, details.UserID, internalWalletURL, walletCallbackURL); err != nil {
			slog.Error("[WALLET SUB] Wallet credit request failed, NACKing for retry", "txn_id", event.ID, "error", err)
			msg.Nack()
			return
		}

		msg.Ack()
	})

	return err
}

// StartMerchantSub listens for incoming Pub/Sub messages and fires the merchant webhook synchronously.
func StartMerchantSub(ctx context.Context, client *pubsub.Client, subID string, maxConcurrent int, encryptionKey string, encryptPayload bool) error {
	sub := client.Subscription(subID)
	sub.ReceiveSettings.MaxOutstandingMessages = maxConcurrent

	slog.Info("[MERCHANT SUB] Subscriber starting", "subscription", subID, "max_concurrent", maxConcurrent)

	err := sub.Receive(ctx, func(ctx context.Context, msg *pubsub.Message) {
		var payload struct {
			Message dispatcher.PaymentEvent `json:"message"`
			Key     string                  `json:"key"`
		}
		if err := json.Unmarshal(msg.Data, &payload); err != nil {
			slog.Error("[MERCHANT SUB] Failed to unmarshal Pub/Sub message", "error", err)
			msg.Nack()
			return
		}

		event := payload.Message

		if event.MerchantID == "" || event.ID == "" {
			slog.Warn("[MERCHANT SUB] Invalid event", "merchant_id", event.MerchantID, "txn_id", event.ID)
			msg.Ack()
			return
		}

		ms := strings.ToLower(event.Status)
		if ms != "success" && ms != "failure" && ms != "failed" {
			msg.Ack()
			return
		}

		slog.Info("[MERCHANT SUB] Processing event", "txn_id", event.ID, "status", event.Status)

		mdbCtx, mdbCancel := context.WithTimeout(ctx, 10*time.Second)
		defer mdbCancel()

		details, err := db.FetchMerchantDetails(mdbCtx, event.MerchantID)
		if err != nil {
			slog.Error("[MERCHANT SUB] Failed to fetch merchant details", "txn_id", event.ID, "error", err)
			msg.Nack()
			return
		}

		isNew, err := db.SaveTransaction(mdbCtx, event, details)
		if err != nil {
			slog.Error("[MERCHANT SUB] Failed to save transaction", "txn_id", event.ID, "error", err)
			msg.Nack()
			return
		}

		if !isNew {
			existing, fetchErr := db.GetTransaction(ctx, event.ID)
			if fetchErr != nil {
				msg.Nack()
				return
			}
			if existing != nil && existing.MerchantNotified {
				slog.Info("[MERCHANT SUB] Merchant already notified. ACKing.", "txn_id", event.ID)
				msg.Ack()
				return
			}
		}

		if details.WebhookURL == "" {
			slog.Warn("[MERCHANT SUB] Webhook URL is empty, skipping dispatch", "txn_id", event.ID)
			db.MarkMerchantNotifiedSkipped(ctx, event.ID, "skipped_no_url")
			msg.Ack()
			return
		}

		evtName := "payment.success"
		if strings.ToLower(event.Status) != "success" {
			evtName = "payment.failure"
		}
		webhookPayload := dispatcher.WebhookPayload{
			Event:        evtName,
			TxnID:        event.ID,
			OrderID:      event.RefID,
			Status:       event.Status,
			Amount:       string(event.Amount),
			Currency:     event.Currency,
			GatewayRefNo: dispatcher.SafeString(event.ReferenceNo),
			Connector:    event.ConnectorCode,
			Timestamp:    time.Now().UTC().Format(time.RFC3339),
		}

		dispatchErr := dispatcher.DispatchWebhook(ctx, webhookPayload, details.WebhookURL, event.MerchantID, encryptionKey, encryptPayload)
		if dispatchErr != nil {
			slog.Error("[MERCHANT SUB] Webhook dispatch failed. NACKing for retry", "txn_id", event.ID, "error", dispatchErr)
			msg.Nack()
			return
		}

		if _, err := db.MarkMerchantNotified(ctx, event.ID); err != nil {
			slog.Error("[MERCHANT SUB] Failed to mark merchant notified in DB, NACKing to avoid duplicates", "txn_id", event.ID, "error", err)
			msg.Nack()
			return
		}
		msg.Ack()
	})

	return err
}
