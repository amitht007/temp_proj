package controllers

import (
	"context"
	"encoding/base64"
	json "github.com/goccy/go-json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"webhook-dispatcher/config"
	"webhook-dispatcher/db"
	"webhook-dispatcher/dispatcher"
)

// buildCallbackFromRecord maps a TransactionRecord into a CallbackEvent for publishing.
// Centralising this mapping means adding a new field only requires a change in one place.
func buildCallbackFromRecord(record *db.TransactionRecord) CallbackEvent {
	return CallbackEvent{
		TxnID:               record.TxnID,
		MerchantID:          record.MerchantID,
		RefID:               record.RefID,
		ReferenceNo:         record.ReferenceNo,
		ConnectorCode:       record.ConnectorCode,
		Amount:              record.Amount,
		Currency:            record.Currency,
		WalletID:            record.WalletID,
		UserID:              record.UserID,
		WalletTransactionID: record.WalletTransactionID,
		Message:             record.Message,
		RRN:                 record.RRN,
		WalletStatus:        record.WalletStatus,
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
	}
}

type stepTimer struct {
	start time.Time
}

func (s *stepTimer) lap() int64 {
	d := time.Since(s.start).Microseconds()
	s.start = time.Now()
	return d
}

// HandleWalletPush godoc
//	@Summary		Process wallet credit push
//	@Description	Receives a GCP Pub/Sub push message, decodes the base64 PaymentEvent, fetches merchant details, calculates fees, saves the transaction to Redis, and fires a wallet credit request. Returns 200 OK immediately after the wallet service accepts the credit request.
//	@Tags			Webhooks
//	@Accept			json
//	@Produce		json
//	@Param			payload	body		PushPayload	true	"Pub/Sub push payload with base64-encoded PaymentEvent"
//	@Success		200		{string}	string		"Acknowledged"
//	@Failure		400		{string}	string		"Bad Request"
//	@Failure		500		{string}	string		"Internal Server Error"
//	@Router			/mpurse/webhook-dispatcher/api/push/wallet [post]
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

		dbCtx, dbCancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer dbCancel()

		s := strings.ToLower(event.Status)
		if s != "success" && s != "failure" && s != "failed" {
			slog.Info("[WALLET OPS 💸] [STEP 1] Ignoring event with irrelevant status", "txn_id", event.ID, "status", event.Status)
			w.WriteHeader(http.StatusOK)
			return
		}

		t := &stepTimer{start: time.Now()}
		var merchantFetchUs, feeApiUs, redisSaveUs, walletApiUs int64

// 
// {
//   "time": "2026-06-02T07:14:52.047989717Z",
//   "level": "INFO",
//   "msg": "[MERCHANT OPS 🛍️] Raw decoded payload",
//   "raw_json": "{\"message\":{\"id\":\"1780384451753972030\",\"merchant_id\":\"MPURSEM0000000082\",\"connector_code\":\"NSDL\",\"reference_no\":\"537969285614207385\",\"amount\":\"1788\",\"currency\":\"INR\",\"status\":\"success\",\"created_at\":\"2026-06-02T07:14:33.435+00:00\",\"updated_at\":\"2026-06-02T07:14:51.998422925+00:00\",\"message\":\"QR - \",\"ref_id\":\"32232312323232515125\",\"rrn\":\"609716388362\",\"user_id\":\"Alex Hunter\",\"wallet_id\":\"602797072483091511\",\"wallet_transaction_id\":null,\"payer_vpa\":\"sangram@nsdl\",\"param1\":\"mprse12@nsdl\",\"param2\":\"8648394758\",\"settlement_status\":false,\"settlement_amount_f\":1737.0,\"fee_f\":51.0,\"fee_gst_f\":0.0,\"surcharge_f\":0.0,\"surcharge_gst_f\":0.0,\"refund_amount_f\":null},\"key\":\"payments_v2\"}"
// }

// direct init flow
// 
// {
//   "time": "2026-06-01T16:33:48.633098221Z",
//   "level": "INFO",
//   "msg": "[WALLET OPS 💸] Raw decoded payload",
//   "raw_json": "{\"message\":{\"id\":\"1780331584852935716\",\"merchant_id\":\"MPURSEM0000000006\",\"connector_code\":\"NSDL\",\"reference_no\":\"534179720835171017\",\"amount\":\"15\",\"currency\":\"INR\",\"status\":\"success\",\"created_at\":\"2026-06-01T16:33:04.941+00:00\",\"updated_at\":\"2026-06-01T16:33:48.476724271+00:00\",\"message\":\"Direct UPI QR initiated\",\"ref_id\":\"ORD_100014\",\"rrn\":\"651884198420\",\"user_id\":\"Alok Kumar Sahoo\",\"wallet_id\":\"604418042230734912\",\"wallet_transaction_id\":null,\"payer_vpa\":\"7894944657@superyes\",\"param1\":\"echozia.mp@nsdlpbma\",\"param2\":\"7894944657\",\"settlement_status\":false,\"settlement_amount_f\":15.75,\"fee_f\":-0.75,\"fee_gst_f\":0.0,\"surcharge_f\":0.0,\"surcharge_gst_f\":0.0,\"refund_amount_f\":null},\"key\":\"payments_v2\"}"
// }

		slog.Info("[WALLET OPS 💸] [STEP 1] Push message received and decoded",
			"step", 1,
			"txn_id", event.ID,
			"merchant_id", event.MerchantID,
			"status", event.Status,
			"amount", string(event.Amount),
			"connector_code", event.ConnectorCode,
			"subscription", payload.Subscription,
		)

		originalAmt, _ := strconv.ParseFloat(string(event.Amount), 64)

		// FETCH USER ID, WALLET ID, ETC. FROM MERCHANTS COLLECTION
		slog.Info("[WALLET OPS 💸] [STEP 2] Fetching merchant details", "step", 2, "txn_id", event.ID, "merchant_id", event.MerchantID)
		details, err := db.FetchMerchantDetails(dbCtx, event.MerchantID)
		merchantFetchUs = t.lap()
		if err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 2] Failed to fetch merchant details", "step", 2, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[WALLET OPS 💸] [STEP 2] Merchant details fetched", "step", 2, "txn_id", event.ID, "wallet_id", details.WalletID, "user_id", details.UserID)

		if event.ConnectorCode == "" || event.Category == "" || event.TxnType == "" {
			slog.Info("[WALLET OPS 💸] Missing critical routing fields (ConnectorCode, Category, or TxnType). Marking transaction as 'failure'.",
				"txn_id", event.ID,
				"connector_code", event.ConnectorCode,
				"category", event.Category,
				"txn_type", event.TxnType,
			)
			s = "failure"
			// event.Status = "failure"
		}

		//  should the failure handling db call take place here itself to avoid any messy redundant calls later
		// ── FAST-TRACK FOR FAILED TRANSACTIONS ──
		if s == "failed" || s == "failure" {
			slog.Info("[WALLET OPS 💸] [FAST-TRACK] Transaction arrived as failed. Bypassing fee calculation and wallet credit.", "txn_id", event.ID)

			
			record, err := db.SaveFastTrackFailedTransaction(dbCtx, event, details, originalAmt)
			redisSaveUs = t.lap()
			if err != nil {
				slog.Error("[WALLET OPS 💸] [FAST-TRACK] Failed to save fast-track failed transaction", "txn_id", event.ID, "error", err)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}

			// 3. Publish to Pub/Sub to notify merchant push
			if record != nil {
				pub.Publish(r.Context(), buildCallbackFromRecord(record))
			}

			slog.Info("[WALLET OPS 💸] Transaction step breakdown (Fast-track failure)",
				"txn_id", event.ID,
				"event_status", event.Status,
				"merchant_fetch_us", merchantFetchUs,
				"redis_save_us", redisSaveUs,
			)

			w.WriteHeader(http.StatusOK)
			return
		}

		// =======================================
		// CALL FEE MANAGEMENT API TO CALCULATE FEES & FINAL SETTLEMENT AMOUNT

		slog.Info("[WALLET OPS 💸] [STEP 3] Calling fee management API", "step", 3, "txn_id", event.ID, "original_amount", originalAmt)
		feeCtx, feeCancel := context.WithTimeout(r.Context(), 10*time.Second)
		feeResp, finalAmount, err := dispatcher.ApplyFee(feeCtx, cfg.FeeMgmtURL, cfg.FeeTriggerURL, originalAmt, event.MerchantID, event.ID, event.ConnectorCode, details.AdminName, event.Status, event.Category, event.TxnType)
		feeCancel()
		feeApiUs = t.lap()
		if err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 3] Fee calculation failed (infrastructure error)", "step", 3, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		
		// Check if it's a synchronous business failure from the Fee API
		if feeResp.Status != "" && feeResp.Status != "SUCCESS" {
			slog.Warn("[WALLET OPS 💸] [STEP 3] Fee API returned business failure. Finalizing transaction as FAILED.", "step", 3, "txn_id", event.ID)
			
			// Override event status to ensure Cassandra writes it as a failure
			// event.Status = "failure"
			event.Message = &feeResp.StatusDesc
			
			record, dbErr := db.SaveFastTrackFailedTransaction(dbCtx, event, details, originalAmt)
			redisSaveUs = t.lap()
			if dbErr != nil {
				slog.Error("[WALLET OPS 💸] [STEP 3] Failed to save Fee API synchronous failure to DB", "txn_id", event.ID, "error", dbErr)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}
			
			// Publish the failed event so the merchant knows about it
			if record != nil {
				pub.Publish(r.Context(), buildCallbackFromRecord(record))
			}
			
			// Return 200 OK to ACK the Pub/Sub message and break the retry loop
			slog.Info("[WALLET OPS 💸] Transaction step breakdown (Fee API failure)",
				"txn_id", event.ID,
				"event_status", event.Status,
				"merchant_fetch_us", merchantFetchUs,
				"fee_api_us", feeApiUs,
				"redis_save_us", redisSaveUs,
			)
			w.WriteHeader(http.StatusOK)
			return
		}
		slog.Info("[WALLET OPS 💸] [STEP 3] Fee calculated successfully",
			"step", 3,
			"txn_id", event.ID,
			"original_amount", originalAmt,
			"fees", feeResp.Fees,
			"operation", feeResp.FeesOperation,
			"settlement_amount", finalAmount,
		)

		// SAVE THE TRANSACTION TO REDIS WITH FEE DETAILS (SO WE HAVE A COMPLETE RECORD BEFORE FIRING WALLET CREDIT)
		slog.Info("[WALLET OPS 💸] [STEP 4] [DB 💾] Saving transaction to Redis (with fee)", "step", 4, "txn_id", event.ID)
		_, err = db.SaveTransaction(dbCtx, event, details, feeResp.Fees, finalAmount)
		redisSaveUs = t.lap()
		if err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 4] Failed to save transaction", "step", 4, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[WALLET OPS 💸] [STEP 4] [DB 💾] Transaction saved!", "step", 4, "txn_id", event.ID)

		// =====================================
		// HIT THE WALLET CREDIT SERVICE TO CREDIT THE MERCHANT'S INTERNAL WALLET
		slog.Info("[WALLET OPS 💸] [STEP 5] Firing wallet credit request",
			"step", 5,
			"txn_id", event.ID,
			"wallet_id", details.WalletID,
			"user_id", details.UserID,
			"settlement_amount", finalAmount,
		)
		walletCtx, walletCancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer walletCancel()
		walletResp, err := dispatcher.FireWalletCredit(walletCtx, event, finalAmount, details.WalletID, details.UserID, cfg.InternalWalletURL, cfg.WalletCallbackURL)
		walletApiUs = t.lap()
		if err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 5] Wallet credit request failed", "step", 5, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}

		// Check if it's a synchronous business failure from the Wallet Service
		if walletResp != nil && (walletResp.WalletStatus == "FAILED" || walletResp.WalletStatus == "failure") {
			slog.Warn("[WALLET OPS 💸] [STEP 5] Wallet credit returned synchronous business failure. Finalizing transaction as FAILED.", "step", 5, "txn_id", event.ID)
			
			// Override event status to ensure Cassandra writes it as a failure
			// event.Status = "failure"
			event.Message = &walletResp.WalletStatusDesc
			
			record, dbErr := db.SaveFastTrackFailedTransaction(dbCtx, event, details, originalAmt)
			redisUpdateUs := t.lap()
			if dbErr != nil {
				slog.Error("[WALLET OPS 💸] [STEP 5] Failed to save synchronous failure to DB", "txn_id", event.ID, "error", dbErr)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}
			
			// Publish the failed event so the merchant knows about it
			if record != nil {
				pub.Publish(r.Context(), buildCallbackFromRecord(record))
			}
			
			// Return 200 OK to ACK the Pub/Sub message and break the retry loop
			slog.Info("[WALLET OPS 💸] Transaction step breakdown (Wallet API sync failure)",
				"txn_id", event.ID,
				"event_status", event.Status,
				"merchant_fetch_us", merchantFetchUs,
				"fee_api_us", feeApiUs,
				"redis_save_us", redisSaveUs,
				"wallet_api_us", walletApiUs,
				"redis_update_us", redisUpdateUs,
			)
			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("[WALLET OPS 💸] [STEP 5] Wallet credit request accepted. Awaiting callback.", "step", 5, "txn_id", event.ID)

		slog.Info("[WALLET OPS 💸] Transaction step breakdown (Success path)",
			"txn_id", event.ID,
			"event_status", event.Status,
			"merchant_fetch_us", merchantFetchUs,
			"fee_api_us", feeApiUs,
			"redis_save_us", redisSaveUs,
			"wallet_api_us", walletApiUs,
		)

		w.WriteHeader(http.StatusOK)
	}
}
