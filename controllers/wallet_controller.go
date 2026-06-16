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
			slog.Info("[WALLET OPS 💸] Missing critical routing fields (ConnectorCode, Category, or TxnType). Marking transaction as 'failure'. Pubsub = ACK",
				"txn_id", event.ID,
				"connector_code", event.ConnectorCode,
				"category", event.Category,
				"txn_type", event.TxnType,
			)
			// ── FAST-TRACK FOR FAILED TRANSACTIONS ──
		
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

		// ── SCENARIO A: INFRASTRUCTURE ERROR & 500s (NACK) ──
		// If err != nil, it means:
		// 1. The network is completely down, DNS failed, or it timed out.
		// 2. OR the Fee API crashed and returned an HTTP 500 (Internal Server Error).
		// We throw a 500 Internal Server Error back to Pub/Sub. 
		// Pub/Sub interprets 500 as a NACK and will automatically RETRY delivering this message later.
		feeApiUs = t.lap()
		if err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 3] Fee calculation failed (infrastructure error)", "step", 3, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError) // <-- NACK (Triggers Retry)
			return
		}
		
		// ── SCENARIO B: BUSINESS FAILURE & 400s (ACK) ──
		// If err == nil but the status is FAILED, it means the Fee API was reachable but explicitly rejected it:
		// 1. HTTP 400 Bad Request (e.g. invalid merchant, missing fields).
		// 2. OR HTTP 200 OK but with a business failure payload.
		// This is a permanent business failure. We process it as a FAILED transaction and return 200 OK.
		// Pub/Sub interprets 200 OK as an ACK and will STOP retrying this message.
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
			w.WriteHeader(http.StatusOK) // <-- ACK (Stops Retry)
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

		isFailed := false
		if strings.ToLower(event.Status) == "failed" || strings.ToLower(event.Status) == "failure" {
			isFailed = true
		}

		walletAmount := finalAmount
		targetWalletURL := cfg.InternalWalletURL
		walletOperation := "credit"

		if isFailed {
			walletAmount = feeResp.Fees
			op := strings.ToLower(feeResp.FeesOperation)
			if op == "debit" {
				targetWalletURL = cfg.InternalWalletDebitURL
				walletOperation = "debit"
			} else if op == "credit" {
				targetWalletURL = cfg.InternalWalletURL
				walletOperation = "credit"
			} else {
				slog.Warn("[WALLET OPS 💸] [STEP 4] Unknown fee operation on failed transaction, defaulting to credit", "operation", op)
				targetWalletURL = cfg.InternalWalletURL
				walletOperation = "credit"
			}
		}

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
		// HIT THE WALLET SERVICE TO DEBIT OR CREDIT THE MERCHANT'S INTERNAL WALLET
		slog.Info("[WALLET OPS 💸] [STEP 5] Firing wallet operation request",
			"step", 5,
			"txn_id", event.ID,
			"wallet_id", details.WalletID,
			"user_id", details.UserID,
			"wallet_amount", walletAmount,
			"wallet_operation", walletOperation,
			"target_url", targetWalletURL,
		)
		walletCtx, walletCancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer walletCancel()
		walletResp, err := dispatcher.FireWalletCredit(walletCtx, event, walletAmount, details.WalletID, details.UserID, targetWalletURL, cfg.WalletCallbackURL)
		
		// ── SCENARIO A: INFRASTRUCTURE ERROR (NACK) ──
		// If err != nil, the Wallet API is completely unreachable (e.g. server crash, timeout).
		// We return 500 to Pub/Sub to NACK the message so it retries later.
		walletApiUs = t.lap()
		if err != nil {
			slog.Error("[WALLET OPS 💸] [STEP 5] Wallet credit request failed", "step", 5, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError) // <-- NACK (Triggers Retry)
			return
		}

		// ── SCENARIO B: BUSINESS FAILURE vs TRANSIENT ERRORS ──
		if walletResp != nil && (walletResp.WalletStatus == "FAILED" || walletResp.WalletStatus == "failure") {
			
			switch walletResp.WalletStatusCode {

			// ════════════════════════════════════════════════
			// TRANSIENT ERRORS (NACK → RETRY)
			// These are infrastructure/balance errors. Retry may succeed.
			// ════════════════════════════════════════════════

			case 6:
				// Type: DB Error | "Error occurred if exception happens in database operation" | "Duplicate key value violates unique constraint"
				// Wallet API's internal database threw an exception or hit a duplicate key.
				// This is a transient infrastructure issue on their side — retry may work.
				// → NACK
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 6] Wallet DB exception / Duplicate txnid. NACKing for retry.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)
				http.Error(w, "Wallet DB Error", http.StatusInternalServerError) // <-- NACK (Triggers Retry)
				return

			case 7:
				// Type: DB Error | "DB Error" | "Error occurred if exception happens in database operation"
				// Generic database operation exception from the Wallet API.
				// This is a transient infrastructure issue on their side — retry may work.
				// → NACK
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 7] Wallet DB operation error. NACKing for retry.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)
				http.Error(w, "Wallet DB Error", http.StatusInternalServerError) // <-- NACK (Triggers Retry)
				return

			case 3:
				// Type: Balance | "API minimum balance not available" | "Minimum balance not available for retailer user"
				// Minimum balance threshold not met for the wallet or API wallet.
				// Merchant may top up — retry makes sense.
				// → NACK
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 3] Wallet minimum balance not available. NACKing for retry.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)
				http.Error(w, "Insufficient Balance", http.StatusInternalServerError) // <-- NACK (Triggers Retry)
				return

			case 4:
				// Type: Balance | "Balance not available" | "API balance not available"
				// Wallet or API wallet has no balance to process the transaction.
				// Merchant may top up — retry makes sense.
				// → NACK
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 4] Wallet balance not available. NACKing for retry.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)
				http.Error(w, "Insufficient Balance", http.StatusInternalServerError) // <-- NACK (Triggers Retry)
				return

			case 5:
				// Type: Balance | "Maximum Balance Limit exceeded of API user" | "Maximum balance limit exceeded of user"
				// Credit would push the wallet above its maximum allowed limit.
				// Could clear after withdrawals — retry makes sense.
				// → NACK
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 5] Wallet maximum balance limit exceeded. NACKing for retry.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)
				http.Error(w, "Max Balance Limit Exceeded", http.StatusInternalServerError) // <-- NACK (Triggers Retry)
				return

			case 21:
				// Type: Lien | "Amount liened but retailer balance not available" | "Amount liened but API balance not available"
				// Amount is liened/blocked but the actual wallet balance is insufficient to clear it.
				// Balance may recover — retry makes sense.
				// → NACK
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 21] Liened amount but insufficient balance. NACKing for retry.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)
				http.Error(w, "Liened Balance Insufficient", http.StatusInternalServerError) // <-- NACK (Triggers Retry)
				return

			case 22:
				// Type: Lien | "Amount liened, please clear the retailer lien amount" | "Amount liened, please clear the API lien amount"
				// A lien is blocking the debit — merchant must clear the lien first.
				// Lien may clear — retry makes sense.
				// → NACK
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 22] Lien amount must be cleared first. NACKing for retry.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)
				http.Error(w, "Clear Lien Amount First", http.StatusInternalServerError) // <-- NACK (Triggers Retry)
				return

			// ════════════════════════════════════════════════
			// PERMANENT BUSINESS FAILURES (ACK → FAIL)
			// These are hard validation/configuration failures. Retrying will never help.
			// ════════════════════════════════════════════════

			case 1:
				// Type: Config | "Wallet ID is not active" | "API Wallet ID is not active" | "Wallet ID/API Wallet ID is not active"
				// The wallet or API wallet is deactivated. Retrying won't re-activate it.
				// → ACK + FAIL
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 1] Wallet/API Wallet is not active. ACKing and finalizing as FAILED.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)

			case 2:
				// Type: Config | "Wallet ID is not available" | "API wallet ID is not available"
				// The wallet or API wallet ID does not exist in the database.
				// → ACK + FAIL
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 2] Wallet/API Wallet ID not found in DB. ACKing and finalizing as FAILED.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)

			case 12:
				// Type: Validation | "Userid/Apiuserid mismatch in wallet/wallet_api" | "Userid mismatch in wallet"
				// The user ID in the request does not match what the Wallet API has on record.
				// → ACK + FAIL
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 12] UserID mismatch between request and wallet record. ACKing and finalizing as FAILED.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)

			case 13:
				// Type: Validation | "Please provide valid walletid/apiwalletid"
				// The wallet ID in the request doesn't match the actual wallet used for the credit/debit (mainly doReversal).
				// → ACK + FAIL
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 13] Invalid walletid/apiwalletid provided. ACKing and finalizing as FAILED.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)

			case 15:
				// Type: Retry Exhausted | "Max retry limit reached for retry of txn" | "max retry limit reached for retry of txn"
				// The Wallet API itself has already exhausted its own internal retry limit. Their system gave up.
				// We should give up too — retrying again from our side won't help.
				// → ACK + FAIL
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 15] Wallet API max retry limit reached. ACKing and finalizing as FAILED.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)

			case 23:
				// Type: Not Found | "no transaction found"
				// No transaction exists with the requested details (mainly hold clear operations).
				// → ACK + FAIL
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 23] No transaction found for hold clear. ACKing and finalizing as FAILED.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)

			case 24:
				// Type: Mismatch | "requested amount for debit hold clearance is different"
				// The amount in the request differs from the actual hold amount on record.
				// → ACK + FAIL
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 24] Hold clearance amount mismatch. ACKing and finalizing as FAILED.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)

			case 25:
				// Type: Duplicate | "requested txnid for clearance is already success"
				// The hold transaction was already successfully cleared. Duplicate request.
				// → ACK + FAIL
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 25] Hold transaction already cleared. ACKing and finalizing as FAILED.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)

			case 26:
				// Type: No Hold | "no hold balance to clear"
				// The wallet has no hold balance to clear — nothing to process.
				// → ACK + FAIL
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE 26] No hold balance to clear on wallet. ACKing and finalizing as FAILED.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)

			case -1:
				// Type: Validation | "Request validation error" | "Error while unmarshalling request or validation error"
				//                  | "Transaction not available with the given transaction ID"
				//                  | "Requested amount is greater than credited/debited amount"
				//                  | "Transaction cannot be refunded after 45 days created date"
				// Catch-all for all request-level validation failures from the Wallet API.
				// → ACK + FAIL
				slog.Warn("[WALLET OPS 💸] [STEP 5] [CODE -1] Wallet API request validation failed. ACKing and finalizing as FAILED.",
					"step", 5, "txn_id", event.ID, "desc", walletResp.WalletStatusDesc)

			default:
				// Unknown/undocumented status code from the Wallet API.
				// Defaulting to ACK + FAIL to be safe and avoid infinite retries on an unknown state.
				// → ACK + FAIL
				slog.Warn("[WALLET OPS 💸] [STEP 5] [UNKNOWN CODE] Unrecognized Wallet failure code. ACKing and finalizing as FAILED.",
					"step", 5, "txn_id", event.ID, "code", walletResp.WalletStatusCode, "desc", walletResp.WalletStatusDesc)
			}
			
			// Override event status to ensure Cassandra writes it as a failure
			// event.Status = "failure"
			event.Message = &walletResp.WalletStatusDesc
			
			record, dbErr := db.SaveFastTrackFailedTransaction(dbCtx, event, details, originalAmt)
			_ = t.lap() // used to be redisUpdateUs but logging was removed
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
