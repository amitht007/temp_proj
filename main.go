package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"webhook-dispatcher/config"
	"webhook-dispatcher/db"
	"webhook-dispatcher/dispatcher"
	"webhook-dispatcher/publisher"
)

func main() {
	// ── 1. Load configuration ───────────────────────────────────────────
	cfg := config.LoadConfig()

	// ── 2. Configure slog with JSON format and debug/info levels ────────
	var level slog.Level
	switch strings.ToLower(cfg.LogLevel) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{
		Level: level,
	}

	var handler slog.Handler
	if strings.ToLower(cfg.LogFormat) == "text" {
		handler = slog.NewTextHandler(os.Stdout, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}
	slog.SetDefault(slog.New(handler))

	slog.Info("Starting webhook-dispatcher microservice...")

	// ── 3. Initialize background context and graceful shutdown signal ───
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	// ── 4. Initialize Database Connection ───────────────────────────────
	if cfg.MongoDBSM != "" {
		err := db.Init(ctx, cfg.MongoDBSM, "webhook-dispatcher", "isu_mpurse_db")
		if err != nil {
			slog.Error("Failed to initialize MongoDB (transactions)", "error", err)
			os.Exit(1)
		}
		slog.Info("MongoDB (transactions) initialized successfully")
	} else {
		slog.Warn("mongo_db_sm not set — transaction writes will fail")
	}

	if cfg.OnboardingDBSM != "" {
		err := db.InitOnboarding(ctx, cfg.OnboardingDBSM, "isu_mpurse_db")
		if err != nil {
			slog.Error("Failed to initialize onboarding MongoDB (merchants)", "error", err)
			os.Exit(1)
		}
		slog.Info("MongoDB (onboarding/merchants) initialized successfully")
	} else {
		slog.Warn("onboarding_db_sm not set — merchant lookups will fail")
	}

	if cfg.CassandraSS != "" {
		if err := db.InitCassandra(ctx, cfg.CassandraSS); err != nil {
			slog.Error("Failed to initialize Cassandra", "error", err)
			os.Exit(1)
		}
		slog.Info("Cassandra initialized successfully")
	}

	// ── 6. Initialize Pub/Sub Publisher ─────────────────────────────────
	pub, err := publisher.New(ctx, cfg.GCPProjectID, cfg.PubSubPublisherTopicID)
	if err != nil {
		slog.Error("Failed to initialize Pub/Sub publisher", "error", err)
		os.Exit(1)
	}
	defer pub.Close()

	// ── 7. Start heartbeat HTTP server ─────────────────────────────────
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		startHeartbeatServer(ctx, cfg, pub)
	}()

	slog.Info("Service is up and running. Awaiting messages...")

	// ── 8. Handle graceful shutdown ─────────────────────────────────────
	sig := <-sigChan
	slog.Info("Shutting down gracefully", "signal", sig.String())

	// Cancel context to stop subscriber Receive loop
	cancel()

	// Wait for subscriber to stop
	wg.Wait()
	slog.Info("Subscribers stopped")

	// Close all DB connections cleanly
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer closeCancel()
	db.Close(closeCtx)
	slog.Info("Database connections closed")

	slog.Info("Graceful shutdown complete")
}

type PushMessage struct {
	Data      string `json:"data"`
	MessageID string `json:"messageId"`
}

type PushPayload struct {
	Message      PushMessage `json:"message"`
	Subscription string      `json:"subscription"`
}

// startHeartbeatServer runs a minimal HTTP server for liveness probe + callback endpoint.
func startHeartbeatServer(ctx context.Context, cfg *config.Config, pub *publisher.Client) {
	mux := http.NewServeMux()

	path := "/HbtChk"
	method := "GET"
	if ep, ok := cfg.Endpoints["health_check"]; ok {
		if ep.Path != "" {
			path = ep.Path
		}
		if ep.Method != "" {
			method = ep.Method
		}
	}

	mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method {
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	// ── 1. Push Handler: Wallet Credit ──
	pushWalletPath := "/mpurse/webhook-dispatcher/api/push/wallet"
	pushWalletMethod := http.MethodPost
	if ep, ok := cfg.Endpoints["push_wallet"]; ok {
		if ep.Path != "" {
			pushWalletPath = ep.Path
		}
		if ep.Method != "" {
			pushWalletMethod = strings.ToUpper(ep.Method)
		}
	}

	slog.Info("[PUSH] Wallet credit endpoint registered", "path", pushWalletPath, "method", pushWalletMethod)
	mux.HandleFunc(pushWalletPath, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != pushWalletMethod {
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}

		var payload PushPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			slog.Error("[WALLET PUSH] [STEP 1] Failed to decode push payload", "error", err)
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}

		data, err := base64.StdEncoding.DecodeString(payload.Message.Data)
		if err != nil {
			slog.Error("[WALLET PUSH] [STEP 1] Failed to decode base64 data", "message_id", payload.Message.MessageID, "error", err)
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}

		// Log the raw payload so we can debug exactly what is missing
		slog.Info("[WALLET PUSH] Raw decoded payload", "raw_json", string(data))

		var msgPayload struct {
			Message dispatcher.PaymentEvent `json:"message"`
			Key     string                  `json:"key"`
		}
		if err := json.Unmarshal(data, &msgPayload); err != nil {
			slog.Error("[WALLET PUSH] [STEP 1] Failed to unmarshal message JSON", "error", err)
			// Return 200 so Pub/Sub drops malformed messages instead of infinite retry
			w.WriteHeader(http.StatusOK)
			return
		}

		event := msgPayload.Message
		if event.MerchantID == "" || event.ID == "" {
			slog.Warn("[WALLET PUSH] [STEP 1] Invalid event — missing txn_id or merchant_id", "merchant_id", event.MerchantID, "txn_id", event.ID)
			w.WriteHeader(http.StatusOK)
			return
		}

		s := strings.ToLower(event.Status)
		if s != "success" && s != "failure" && s != "failed" {
			slog.Info("[WALLET PUSH] [STEP 1] Ignoring event with irrelevant status", "txn_id", event.ID, "status", event.Status)
			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("[WALLET PUSH] [STEP 1] Push message received and decoded",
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

		slog.Info("[WALLET PUSH] [STEP 2] Fetching merchant details", "step", 2, "txn_id", event.ID, "merchant_id", event.MerchantID)
		details, err := db.FetchMerchantDetails(dbCtx, event.MerchantID)
		if err != nil {
			slog.Error("[WALLET PUSH] [STEP 2] Failed to fetch merchant details", "step", 2, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[WALLET PUSH] [STEP 2] Merchant details fetched", "step", 2, "txn_id", event.ID, "wallet_id", details.WalletID, "user_id", details.UserID)

		slog.Info("[WALLET PUSH] [STEP 3] Saving transaction to MongoDB", "step", 3, "txn_id", event.ID)
		isNew, err := db.SaveTransaction(dbCtx, event, details)
		if err != nil {
			slog.Error("[WALLET PUSH] [STEP 3] Failed to save transaction", "step", 3, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}

		if !isNew {
			slog.Info("[WALLET PUSH] [STEP 3] Transaction already exists, checking callback status", "step", 3, "txn_id", event.ID)
			existing, fetchErr := db.GetTransaction(r.Context(), event.ID)
			if fetchErr != nil {
				slog.Error("[WALLET PUSH] [STEP 3] Failed to fetch existing transaction", "step", 3, "txn_id", event.ID, "error", fetchErr)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}
			if existing != nil && existing.CallbackStatus == "200" {
				slog.Info("[WALLET PUSH] [STEP 3] Transaction fully processed by wallet. ACKing.", "step", 3, "txn_id", event.ID)
				w.WriteHeader(http.StatusOK)
				return
			}
			slog.Info("[WALLET PUSH] [STEP 3] Transaction exists but not yet processed, proceeding", "step", 3, "txn_id", event.ID)
		}

		var originalAmt float64
		fmt.Sscanf(string(event.Amount), "%f", &originalAmt)

		slog.Info("[WALLET PUSH] [STEP 4] Calling fee management API", "step", 4, "txn_id", event.ID, "original_amount", originalAmt)
		feeCtx, feeCancel := context.WithTimeout(r.Context(), 10*time.Second)
		feeResp, finalAmount, err := dispatcher.ApplyFee(feeCtx, cfg.FeeMgmtURL, originalAmt, event.MerchantID, event.ID, event.ConnectorCode)
		feeCancel()
		if err != nil {
			slog.Error("[WALLET PUSH] [STEP 4] Fee calculation failed", "step", 4, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[WALLET PUSH] [STEP 4] Fee calculated successfully",
			"step", 4,
			"txn_id", event.ID,
			"original_amount", originalAmt,
			"fees", feeResp.Fees,
			"operation", feeResp.FeesOperation,
			"settlement_amount", finalAmount,
		)

		if err := db.UpdateFeeDetails(r.Context(), event.ID, feeResp.Fees, finalAmount); err != nil {
			slog.Error("[WALLET PUSH] [STEP 4] Failed to update fee details in DB", "step", 4, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[WALLET PUSH] [STEP 4] Fee details persisted to MongoDB", "step", 4, "txn_id", event.ID)

		slog.Info("[WALLET PUSH] [STEP 5] Firing wallet credit request",
			"step", 5,
			"txn_id", event.ID,
			"wallet_id", details.WalletID,
			"user_id", details.UserID,
			"settlement_amount", finalAmount,
		)
		if err := dispatcher.FireWalletCredit(r.Context(), event, finalAmount, details.WalletID, details.UserID, cfg.InternalWalletURL, cfg.WalletCallbackURL); err != nil {
			slog.Error("[WALLET PUSH] [STEP 5] Wallet credit request failed", "step", 5, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[WALLET PUSH] [STEP 5] Wallet credit request accepted. Awaiting callback.", "step", 5, "txn_id", event.ID)

		w.WriteHeader(http.StatusOK)
	})

	// ── 2. Push Handler: Merchant Notify ──
	pushMerchantPath := "/mpurse/webhook-dispatcher/api/push/merchant"
	pushMerchantMethod := http.MethodPost
	if ep, ok := cfg.Endpoints["push_merchant"]; ok {
		if ep.Path != "" {
			pushMerchantPath = ep.Path
		}
		if ep.Method != "" {
			pushMerchantMethod = strings.ToUpper(ep.Method)
		}
	}

	slog.Info("[PUSH] Merchant notify endpoint registered", "path", pushMerchantPath, "method", pushMerchantMethod)
	mux.HandleFunc(pushMerchantPath, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != pushMerchantMethod {
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}

		var payload PushPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			slog.Error("[MERCHANT PUSH] [STEP 1] Failed to decode push payload", "error", err)
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}

		data, err := base64.StdEncoding.DecodeString(payload.Message.Data)
		if err != nil {
			slog.Error("[MERCHANT PUSH] [STEP 1] Failed to decode base64 data", "message_id", payload.Message.MessageID, "error", err)
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}

		// Log the raw payload so we can debug exactly what is missing
		slog.Info("[MERCHANT PUSH] Raw decoded payload", "raw_json", string(data))

		var msgPayload struct {
			Message dispatcher.PaymentEvent `json:"message"`
			Key     string                  `json:"key"`
		}
		if err := json.Unmarshal(data, &msgPayload); err != nil {
			slog.Error("[MERCHANT PUSH] [STEP 1] Failed to unmarshal message JSON", "error", err)
			w.WriteHeader(http.StatusOK)
			return
		}

		event := msgPayload.Message
		if event.MerchantID == "" || event.ID == "" {
			slog.Warn("[MERCHANT PUSH] [STEP 1] Invalid event — missing txn_id or merchant_id", "merchant_id", event.MerchantID, "txn_id", event.ID)
			w.WriteHeader(http.StatusOK)
			return
		}

		ms := strings.ToLower(event.Status)
		if ms != "success" && ms != "failure" && ms != "failed" {
			slog.Info("[MERCHANT PUSH] [STEP 1] Ignoring event with irrelevant status", "txn_id", event.ID, "status", event.Status)
			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("[MERCHANT PUSH] [STEP 1] Push message received and decoded",
			"step", 1,
			"txn_id", event.ID,
			"merchant_id", event.MerchantID,
			"status", event.Status,
			"subscription", payload.Subscription,
		)

		mdbCtx, mdbCancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer mdbCancel()

		slog.Info("[MERCHANT PUSH] [STEP 2] Fetching merchant details", "step", 2, "txn_id", event.ID, "merchant_id", event.MerchantID)
		details, err := db.FetchMerchantDetails(mdbCtx, event.MerchantID)
		if err != nil {
			slog.Error("[MERCHANT PUSH] [STEP 2] Failed to fetch merchant details", "step", 2, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[MERCHANT PUSH] [STEP 2] Merchant details fetched", "step", 2, "txn_id", event.ID, "webhook_url", details.WebhookURL)

		slog.Info("[MERCHANT PUSH] [STEP 3] Saving transaction to MongoDB", "step", 3, "txn_id", event.ID)
		isNew, err := db.SaveTransaction(mdbCtx, event, details)
		if err != nil {
			slog.Error("[MERCHANT PUSH] [STEP 3] Failed to save transaction", "step", 3, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}

		if !isNew {
			slog.Info("[MERCHANT PUSH] [STEP 3] Transaction already exists, checking merchant_notified", "step", 3, "txn_id", event.ID)
			existing, fetchErr := db.GetTransaction(r.Context(), event.ID)
			if fetchErr != nil {
				slog.Error("[MERCHANT PUSH] [STEP 3] Failed to fetch existing transaction", "step", 3, "txn_id", event.ID, "error", fetchErr)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}
			if existing != nil && existing.MerchantNotified {
				slog.Info("[MERCHANT PUSH] [STEP 3] Merchant already notified. ACKing.", "step", 3, "txn_id", event.ID)
				w.WriteHeader(http.StatusOK)
				return
			}
			slog.Info("[MERCHANT PUSH] [STEP 3] Merchant not yet notified, proceeding", "step", 3, "txn_id", event.ID)
		}

		if details.WebhookURL == "" {
			slog.Warn("[MERCHANT PUSH] [STEP 4] No webhook URL configured for merchant, skipping dispatch", "step", 4, "merchant_id", event.MerchantID, "txn_id", event.ID)
			if err := db.MarkMerchantNotifiedSkipped(r.Context(), event.ID, "no_webhook_url"); err != nil {
				slog.Error("[MERCHANT PUSH] [STEP 4] Failed to mark merchant notified as skipped", "step", 4, "txn_id", event.ID, "error", err)
			}
			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("[MERCHANT PUSH] [STEP 4] Firing merchant webhook notification", "step", 4, "txn_id", event.ID, "webhook_url", details.WebhookURL)

		var originalAmt float64
		fmt.Sscanf(string(event.Amount), "%f", &originalAmt)

		finalAmount := originalAmt
		consistentStatus := "failed"
		if ms == "success" {
			consistentStatus = "success"
		}

		slog.Info("[MERCHANT PUSH] [STEP 4] Calling fee management API", "step", 4, "txn_id", event.ID, "original_amount", originalAmt)
		feeCtx, feeCancel := context.WithTimeout(r.Context(), 10*time.Second)
		feeResp, calculatedAmount, err := dispatcher.ApplyFee(feeCtx, cfg.FeeMgmtURL, originalAmt, event.MerchantID, event.ID, event.ConnectorCode)
		feeCancel()
		if err != nil {
			slog.Error("[MERCHANT PUSH] [STEP 4] Fee calculation failed", "step", 4, "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		finalAmount = calculatedAmount
		slog.Info("[MERCHANT PUSH] [STEP 4] Fee calculated successfully",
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
			slog.Error("[MERCHANT PUSH] [STEP 4] Webhook dispatch failed", "step", 4, "txn_id", event.ID, "webhook_url", details.WebhookURL, "error", err)
			if shouldRetry {
				slog.Info("[MERCHANT PUSH] [STEP 4] NACKing message to Pub/Sub (will retry)", "step", 4, "txn_id", event.ID)
				http.Error(w, "Internal Error", http.StatusInternalServerError)
				return
			}
			slog.Info("[MERCHANT PUSH] [STEP 4] ACKing message to Pub/Sub (non-retryable error)", "step", 4, "txn_id", event.ID)
			// For non-retryable errors (e.g. 404), we still mark it as notified so we don't attempt it again
			// if Pub/Sub randomly redelivers it.
		} else {
			slog.Info("[MERCHANT PUSH] [STEP 4] Merchant webhook dispatched successfully", "step", 4, "txn_id", event.ID)
		}

		if _, err := db.MarkMerchantNotified(r.Context(), event.ID); err != nil {
			slog.Error("[MERCHANT PUSH] [STEP 4] Failed to mark merchant_notified", "txn_id", event.ID, "error", err)
			http.Error(w, "Internal Error", http.StatusInternalServerError)
			return
		}
		slog.Info("[MERCHANT PUSH] [STEP 4] merchant_notified marked true", "step", 4, "txn_id", event.ID)

		w.WriteHeader(http.StatusOK)
	})

	cbPath := "/mpurse/webhook-dispatcher/api/callback"
	cbMethod := "POST"
	if ep, ok := cfg.Endpoints["callback"]; ok {
		if ep.Path != "" {
			cbPath = ep.Path
		}
		if ep.Method != "" {
			cbMethod = strings.ToUpper(ep.Method)
		}
	}

	mux.HandleFunc(cbPath, func(w http.ResponseWriter, r *http.Request) {
		slog.Info("[CALLBACK API] Received incoming request", "method", r.Method, "url", r.URL.String())

		if r.Method != cbMethod {
			slog.Warn("[CALLBACK API] Rejected due to invalid method", "expected", cbMethod, "got", r.Method)
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}

		// Read raw body for logging
		rawBody, err := io.ReadAll(r.Body)
		if err != nil {
			slog.Error("[CALLBACK API] Failed to read request body", "error", err)
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}
		slog.Info("[CALLBACK API] Raw payload received", "body", string(rawBody))

		var payload db.WalletCallbackPayload
		if err := json.Unmarshal(rawBody, &payload); err != nil {
			slog.Error("[CALLBACK API] JSON decode failed", "error", err, "body", string(rawBody))
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}

		if payload.TxnID == "" || payload.WalletStatus == "" {
			http.Error(w, "Missing txnid or walletStatus", http.StatusBadRequest)
			return
		}

		record, err := db.UpdateWalletCallback(r.Context(), payload)
		if err != nil {
			slog.Error("[STEP 4.1] failed to process wallet callback", "step", "4.1", "txn_id", payload.TxnID, "error", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
			return
		}

		if record == nil {
			// Not found in MongoDB
			http.Error(w, "Transaction Not Found", http.StatusNotFound)
			return
		}

		// ── ALWAYS publish to Pub/Sub topic after every callback (success or failure) ──
		pub.Publish(r.Context(), publisher.CallbackEvent{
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
			WalletStatus:        payload.WalletStatus,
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

		// ── Final Step: Return success to Wallet ──
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"message":"callback processed successfully"}`))
	})

	srv := &http.Server{
		Addr:         ":8080",
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  30 * time.Second,
	}

	// Start listening in a nested goroutine so we can block on ctx below.
	go func() {
		slog.Info("Server listening", "addr", srv.Addr, "path", path)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("Server error", "error", err)
		}
	}()

	// Block until the main context is cancelled (SIGTERM / SIGINT).
	<-ctx.Done()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("Heartbeat server shutdown error", "error", err)
	}
}
