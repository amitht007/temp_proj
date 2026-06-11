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

// HandleMerchantPush godoc
//	@Summary		Process merchant webhook push
//	@Description	Receives a GCP Pub/Sub push message for merchant webhook notification. Decodes the base64 payload, validates the event, and fires the merchant's registered webhook_url with the transaction result.
//	@Tags			Webhooks
//	@Accept			json
//	@Produce		json
//	@Param			payload	body		PushPayload	true	"Pub/Sub push payload with base64-encoded PaymentEvent"
//	@Success		200		{string}	string		"Acknowledged"
//	@Failure		400		{string}	string		"Bad Request"
//	@Router			/mpurse/webhook-dispatcher/api/push/merchant [post]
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

		fetchCtx, fetchCancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer fetchCancel()

		// =========================
		// STEP 2: FETCH MERCHANT DETAILS FROM DB (TO GET WEBHOOK URL, ETC.)
		// =========================
		slog.Info("[MERCHANT OPS 🛍️] [STEP 2] Fetching merchant details", "step", 2, "txn_id", event.ID, "merchant_id", event.MerchantID)
		details, err := db.FetchMerchantDetails(fetchCtx, event.MerchantID)
		if err != nil {
			slog.Error("[MERCHANT OPS 🛍️] [STEP 2] Failed to fetch merchant details", "step", 2, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[MERCHANT OPS 🛍️] [STEP 2] Merchant details fetched", "step", 2, "txn_id", event.ID, "webhook_url", details.WebhookURL)

		if details.WebhookURL == "" {
			slog.Warn("[MERCHANT OPS 🛍️] [STEP 4] No webhook URL configured for merchant, skipping dispatch", "step", 4, "merchant_id", event.MerchantID, "txn_id", event.ID)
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

		slog.Info("[MERCHANT OPS 🛍️] [STEP 4] Using original amount (fee API bypassed in merchant ops)",
			"step", 4,
			"txn_id", event.ID,
			"amount", finalAmount,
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
		// Hitting the Webhook Dispatcher to send the message to the merchant's webhook
		shouldRetry, err := dispatcher.DispatchWebhook(dispatchCtx, wbPayload, details.WebhookURL, event.MerchantID, cfg.EncryptionKey, cfg.EncryptPayload)
		if err != nil {
			slog.Error("[MERCHANT OPS 🛍️] [STEP 4] Webhook dispatch failed", "step", 4, "txn_id", event.ID, "webhook_url", details.WebhookURL, "error", err)
			if shouldRetry {
				// NACK based on the http status to trigger a retry in Pub/Sub
				slog.Info("[MERCHANT OPS 🛍️] [STEP 4] NACKing message to Pub/Sub (will retry)", "step", 4, "txn_id", event.ID)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}
			slog.Info("[MERCHANT OPS 🛍️] [STEP 4] ACKing message to Pub/Sub (non-retryable error)", "step", 4, "txn_id", event.ID)
			slog.Info("[MERCHANT OPS 🛍️] [STEP 4] merchant_notified NOT marked true due to non-retryable error", "step", 4, "txn_id", event.ID)
		} else {
			// ack based on the http status
			slog.Info("[MERCHANT OPS 🛍️] [STEP 4] Merchant webhook dispatched successfully — ACKing", "step", 4, "txn_id", event.ID)
		}

		w.WriteHeader(http.StatusOK)
	}
}
