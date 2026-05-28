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

func HandleWalletPush(cfg *config.Config, pub *PublisherClient) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var payload PushPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 1] Failed to decode push payload", "error", err)
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}

		data, err := base64.StdEncoding.DecodeString(payload.Message.Data)
		if err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 1] Failed to decode base64 data", "message_id", payload.Message.MessageID, "error", err)
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}

		// Log the raw payload so we can debug exactly what is missing
		slog.Info("[WALLET OPS 💸] Raw decoded payload", "raw_json", string(data))

		var msgPayload struct {
			Message dispatcher.PaymentEvent `json:"message"`
			Key     string                  `json:"key"`
		}
		if err := json.Unmarshal(data, &msgPayload); err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 1] Failed to unmarshal message JSON", "error", err)
			// Return 200 so Pub/Sub drops malformed messages instead of infinite retry
			w.WriteHeader(http.StatusOK)
			return
		}

		event := msgPayload.Message
		if event.MerchantID == "" || event.ID == "" {
			slog.Warn("[WALLET OPS 💸] [STEP 1] Invalid event — missing txn_id or merchant_id", "merchant_id", event.MerchantID, "txn_id", event.ID)
			w.WriteHeader(http.StatusOK)
			return
		}

		s := strings.ToLower(event.Status)
		if s != "success" && s != "failure" && s != "failed" {
			slog.Info("[WALLET OPS 💸] [STEP 1] Ignoring event with irrelevant status", "txn_id", event.ID, "status", event.Status)
			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("[WALLET OPS 💸] [STEP 1] Push message received and decoded",
			"step", 1,
			"txn_id", event.ID,
			"merchant_id", event.MerchantID,
			"status", event.Status,
			"amount", string(event.Amount),
			"connector_code", event.ConnectorCode,
			"subscription", payload.Subscription,
		)

		dbCtx, dbCancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer dbCancel()

		slog.Info("[WALLET OPS 💸] [STEP 2] Fetching merchant details", "step", 2, "txn_id", event.ID, "merchant_id", event.MerchantID)
		details, err := db.FetchMerchantDetails(dbCtx, event.MerchantID)
		if err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 2] Failed to fetch merchant details", "step", 2, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[WALLET OPS 💸] [STEP 2] Merchant details fetched", "step", 2, "txn_id", event.ID, "wallet_id", details.WalletID, "user_id", details.UserID)

		slog.Info("[WALLET OPS 💸] [STEP 3] [DB 💾] Saving transaction to MongoDB", "step", 3, "txn_id", event.ID)
		isNew, err := db.SaveTransaction(dbCtx, event, details)
		if err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 3] Failed to save transaction", "step", 3, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}

		if !isNew {
			slog.Info("[WALLET OPS 💸] [STEP 3] Transaction already exists, checking callback status", "step", 3, "txn_id", event.ID)
			existing, fetchErr := db.GetTransaction(r.Context(), event.ID)
			if fetchErr != nil {
				slog.Error("[WALLET OPS 💸] [STEP 3] Failed to fetch existing transaction", "step", 3, "txn_id", event.ID, "error", fetchErr)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}
			if existing != nil && existing.CallbackStatus == "200" {
				slog.Info("[WALLET OPS 💸] [STEP 3] Transaction fully processed by wallet. ACKing.", "step", 3, "txn_id", event.ID)
				w.WriteHeader(http.StatusOK)
				return
			}
			slog.Info("[WALLET OPS 💸] [STEP 3] Transaction exists but not yet processed, proceeding", "step", 3, "txn_id", event.ID)
		}

		var originalAmt float64
		fmt.Sscanf(string(event.Amount), "%f", &originalAmt)

		// ── FAST-TRACK FOR FAILED TRANSACTIONS ──
		if s == "failed" || s == "failure" {
			slog.Info("[WALLET OPS 💸] [FAST-TRACK] Transaction arrived as failed. Bypassing fee calculation and wallet credit.", "txn_id", event.ID)

			// 1. Update Fee DB with 0 fees, passing through original amount
			if err := db.UpdateFeeDetails(r.Context(), event.ID, 0, originalAmt); err != nil {
				slog.Error("[WALLET OPS 💸] [FAST-TRACK] Failed to update fee details for failed transaction", "txn_id", event.ID, "error", err)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}

			// 2. Simulate Wallet Callback failure so DB registers the failure correctly
			fakePayload := db.WalletCallbackPayload{
				TxnID:            event.ID,
				WalletStatus:     "FAILED",
				WalletStatusDesc: "Transaction failed upstream before wallet credit",
				WalletStatusCode: 500, // generic failure code
			}
			record, err := db.UpdateWalletCallback(r.Context(), fakePayload)
			if err != nil {
				slog.Error("[WALLET OPS 💸] [FAST-TRACK] Failed to update wallet callback for failed transaction", "txn_id", event.ID, "error", err)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}

			// 3. Publish to Pub/Sub to notify merchant push
			if record != nil {
				pub.Publish(r.Context(), CallbackEvent{
					TxnID:               record.TxnID,
					MerchantID:          record.MerchantID,
					RefID:               record.RefID,
					ReferenceNo:         record.ReferenceNo,
					ConnectorCode:       record.ConnectorCode,
					PaymentHubStatus:    record.PaymentHubStatus,
					Amount:              fmt.Sprintf("%.2f", record.SettlementAmountF),
					Currency:            record.Currency,
					WalletID:            record.WalletID,
					UserID:              record.UserID,
					WalletTransactionID: record.WalletTransactionID,
					Message:             record.Message,
					RRN:                 record.RRN,
					CallbackStatus:      record.CallbackStatus,
					MerchantNotified:    record.MerchantNotified,
					WalletStatus:        fakePayload.WalletStatus,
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
			}

			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("[WALLET OPS 💸] [STEP 4] Calling fee management API", "step", 4, "txn_id", event.ID, "original_amount", originalAmt)
		feeCtx, feeCancel := context.WithTimeout(r.Context(), 10*time.Second)
		feeResp, finalAmount, err := dispatcher.ApplyFee(feeCtx, cfg.FeeMgmtURL, cfg.FeeTriggerURL, originalAmt, event.MerchantID, event.ID, event.ConnectorCode)
		feeCancel()
		if err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 4] Fee calculation failed", "step", 4, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[WALLET OPS 💸] [STEP 4] Fee calculated successfully",
			"step", 4,
			"txn_id", event.ID,
			"original_amount", originalAmt,
			"fees", feeResp.Fees,
			"operation", feeResp.FeesOperation,
			"settlement_amount", finalAmount,
		)

		if err := db.UpdateFeeDetails(r.Context(), event.ID, feeResp.Fees, finalAmount); err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 4] Failed to [DB 💾] update fee details in DB", "step", 4, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[WALLET OPS 💸] [STEP 4] Fee [DB 💾] details persisted to MongoDB", "step", 4, "txn_id", event.ID)

		slog.Info("[WALLET OPS 💸] [STEP 5] Firing wallet credit request",
			"step", 5,
			"txn_id", event.ID,
			"wallet_id", details.WalletID,
			"user_id", details.UserID,
			"settlement_amount", finalAmount,
		)
		if err := dispatcher.FireWalletCredit(r.Context(), event, finalAmount, details.WalletID, details.UserID, cfg.InternalWalletURL, cfg.WalletCallbackURL); err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 5] Wallet credit request failed", "step", 5, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[WALLET OPS 💸] [STEP 5] Wallet credit request accepted. Awaiting callback.", "step", 5, "txn_id", event.ID)

		w.WriteHeader(http.StatusOK)
	}
}
