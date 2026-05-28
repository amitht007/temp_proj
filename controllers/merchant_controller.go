package controllers

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"webhook-dispatcher/config"
	"webhook-dispatcher/db"
	"webhook-dispatcher/dispatcher"
)

func HandleMerchantPush(cfg *config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var payload PushPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			slog.Error("[MERCHANT OPS 🛍️] [STEP 1] Failed to decode push payload", "error", err)
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}

		data, err := base64.StdEncoding.DecodeString(payload.Message.Data)
		if err != nil {
			slog.Error("[MERCHANT OPS 🛍️] [STEP 1] Failed to decode base64 data", "message_id", payload.Message.MessageID, "error", err)
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}

		// Log the raw payload so we can debug exactly what is missing
		slog.Info("[MERCHANT OPS 🛍️] Raw decoded payload", "raw_json", string(data))

		var msgPayload struct {
			Message dispatcher.PaymentEvent `json:"message"`
			Key     string                  `json:"key"`
		}
		if err := json.Unmarshal(data, &msgPayload); err != nil {
			slog.Error("[MERCHANT OPS 🛍️] [STEP 1] Failed to unmarshal message JSON", "error", err)
			w.WriteHeader(http.StatusOK)
			return
		}

		event := msgPayload.Message
		if event.MerchantID == "" || event.ID == "" {
			slog.Warn("[MERCHANT OPS 🛍️] [STEP 1] Invalid event — missing txn_id or merchant_id", "merchant_id", event.MerchantID, "txn_id", event.ID)
			w.WriteHeader(http.StatusOK)
			return
		}

		ms := strings.ToLower(event.Status)
		if ms != "success" && ms != "failure" && ms != "failed" {
			slog.Info("[MERCHANT OPS 🛍️] [STEP 1] Ignoring event with irrelevant status", "txn_id", event.ID, "status", event.Status)
			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("[MERCHANT OPS 🛍️] [STEP 1] Push message received and decoded",
			"step", 1,
			"txn_id", event.ID,
			"merchant_id", event.MerchantID,
			"status", event.Status,
			"subscription", payload.Subscription,
		)

		mdbCtx, mdbCancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer mdbCancel()

		slog.Info("[MERCHANT OPS 🛍️] [STEP 2] Fetching merchant details", "step", 2, "txn_id", event.ID, "merchant_id", event.MerchantID)
		details, err := db.FetchMerchantDetails(mdbCtx, event.MerchantID)
		if err != nil {
			slog.Error("[MERCHANT OPS 🛍️] [STEP 2] Failed to fetch merchant details", "step", 2, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[MERCHANT OPS 🛍️] [STEP 2] Merchant details fetched", "step", 2, "txn_id", event.ID, "webhook_url", details.WebhookURL)

		slog.Info("[MERCHANT OPS 🛍️] [STEP 3] [DB 💾] Saving transaction to MongoDB", "step", 3, "txn_id", event.ID)
		isNew, err := db.SaveTransaction(mdbCtx, event, details)
		if err != nil {
			slog.Error("[MERCHANT OPS 🛍️] [STEP 3] Failed to save transaction", "step", 3, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}

		if !isNew {
			slog.Info("[MERCHANT OPS 🛍️] [STEP 3] Transaction already exists, checking merchant_notified", "step", 3, "txn_id", event.ID)
			existing, fetchErr := db.GetTransaction(r.Context(), event.ID)
			if fetchErr != nil {
				slog.Error("[MERCHANT OPS 🛍️] [STEP 3] Failed to fetch existing transaction", "step", 3, "txn_id", event.ID, "error", fetchErr)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}
			if existing != nil && existing.MerchantNotified {
				slog.Info("[MERCHANT OPS 🛍️] [STEP 3] Merchant already notified. ACKing.", "step", 3, "txn_id", event.ID)
				w.WriteHeader(http.StatusOK)
				return
			}
			slog.Info("[MERCHANT OPS 🛍️] [STEP 3] Merchant not yet notified, proceeding", "step", 3, "txn_id", event.ID)
		}

		if details.WebhookURL == "" {
			slog.Warn("[MERCHANT OPS 🛍️] [STEP 4] No webhook URL configured for merchant, skipping dispatch", "step", 4, "merchant_id", event.MerchantID, "txn_id", event.ID)
			if err := db.MarkMerchantNotifiedSkipped(r.Context(), event.ID, "no_webhook_url"); err != nil {
				slog.Error("[MERCHANT OPS 🛍️] [STEP 4] Failed to mark merchant notified as skipped", "step", 4, "txn_id", event.ID, "error", err)
			}
			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("[MERCHANT OPS 🛍️] [STEP 4] Firing merchant webhook notification", "step", 4, "txn_id", event.ID, "webhook_url", details.WebhookURL)

		var originalAmt float64
		fmt.Sscanf(string(event.Amount), "%f", &originalAmt)

		finalAmount := originalAmt
		consistentStatus := "failed"
		if ms == "success" {
			consistentStatus = "success"
		}

		slog.Info("[MERCHANT OPS 🛍️] [STEP 4] Calling fee management API", "step", 4, "txn_id", event.ID, "original_amount", originalAmt)
		feeCtx, feeCancel := context.WithTimeout(r.Context(), 10*time.Second)
		feeResp, calculatedAmount, err := dispatcher.ApplyFee(feeCtx, cfg.FeeMgmtURL, cfg.FeeTriggerURL, originalAmt, event.MerchantID, event.ID, event.ConnectorCode)
		feeCancel()
		if err != nil {
			slog.Error("[MERCHANT OPS 🛍️] [STEP 4] Fee calculation failed", "step", 4, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		finalAmount = calculatedAmount
		slog.Info("[MERCHANT OPS 🛍️] [STEP 4] Fee calculated successfully",
			"step", 4,
			"txn_id", event.ID,
			"original_amount", originalAmt,
			"fees", feeResp.Fees,
			"operation", feeResp.FeesOperation,
			"settlement_amount", finalAmount,
		)

		dispatchCtx, dispatchCancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer dispatchCancel()

		wbPayload := dispatcher.WebhookPayload{
			TxnID:     event.ID,
			OrderID:   event.RefID,
			Status:    consistentStatus,
			Amount:    fmt.Sprintf("%.2f", finalAmount),
			Currency:  event.Currency,
			Connector: event.ConnectorCode,
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		}

		shouldRetry, err := dispatcher.DispatchWebhook(dispatchCtx, wbPayload, details.WebhookURL, event.MerchantID, cfg.EncryptionKey, cfg.EncryptPayload)
		if err != nil {
			slog.Error("[MERCHANT OPS 🛍️] [STEP 4] Webhook dispatch failed", "step", 4, "txn_id", event.ID, "webhook_url", details.WebhookURL, "error", err)
			if shouldRetry {
				slog.Info("[MERCHANT OPS 🛍️] [STEP 4] NACKing message to Pub/Sub (will retry)", "step", 4, "txn_id", event.ID)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}
			slog.Info("[MERCHANT OPS 🛍️] [STEP 4] ACKing message to Pub/Sub (non-retryable error)", "step", 4, "txn_id", event.ID)
			slog.Info("[MERCHANT OPS 🛍️] [STEP 4] merchant_notified NOT marked true due to non-retryable error", "step", 4, "txn_id", event.ID)
		} else {
			slog.Info("[MERCHANT OPS 🛍️] [STEP 4] Merchant webhook dispatched successfully", "step", 4, "txn_id", event.ID)
			if _, err := db.MarkMerchantNotified(r.Context(), event.ID); err != nil {
				slog.Error("[MERCHANT OPS 🛍️] [STEP 4] Failed to mark merchant_notified", "txn_id", event.ID, "error", err)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}
			slog.Info("[MERCHANT OPS 🛍️] [STEP 4] merchant_notified marked true", "step", 4, "txn_id", event.ID)
		}

		w.WriteHeader(http.StatusOK)
	}
}
