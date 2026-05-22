package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"cloud.google.com/go/pubsub"

	"webhook-dispatcher/config"
	"webhook-dispatcher/db"
	"webhook-dispatcher/publisher"
	"webhook-dispatcher/subscriber"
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

	// ── 6. Start the Wallet Subscriber ───────────────────────────────────────
	wg.Add(1)
	go func() {
		defer wg.Done()
		startSubscriberWithBackoff(ctx, cfg, "wallet", func(c *pubsub.Client) error {
			return subscriber.StartWalletSub(ctx, c, cfg.PubSubWalletSubID, cfg.WebhookMaxConcurrent, cfg.InternalWalletURL, cfg.WalletCallbackURL)
		})
	}()

	// ── 7. Start the Merchant Subscriber ─────────────────────────────────────
	wg.Add(1)
	go func() {
		defer wg.Done()
		startSubscriberWithBackoff(ctx, cfg, "merchant", func(c *pubsub.Client) error {
			return subscriber.StartMerchantSub(ctx, c, cfg.PubSubMerchantSubID, cfg.WebhookMaxConcurrent, cfg.EncryptionKey, cfg.EncryptPayload)
		})
	}()

	slog.Info("Service is up and running. Awaiting messages...")

	// ── 8. Handle graceful shutdown ─────────────────────────────────────
	sig := <-sigChan
	slog.Info("Shutting down gracefully", "signal", sig.String())

	// Cancel context to stop subscriber Receive loop
	cancel()

	// Wait for subscriber to stop
	wg.Wait()
	slog.Info("Subscriber stopped")

	// [MULTI-TENANT] Close DB connection pool
	// slog.Info("Closing database connection pool")
	// dbPool.Close()

	slog.Info("Graceful shutdown complete")
}

// startSubscriberWithBackoff is a generic wrapper to run subscribers with reconnect logic
func startSubscriberWithBackoff(ctx context.Context, cfg *config.Config, name string, startFn func(*pubsub.Client) error) {
	baseDelay := 2 * time.Second
	maxDelay := 60 * time.Second
	delay := baseDelay

	for {
		if ctx.Err() != nil {
			return
		}

		pubsubClient, err := pubsub.NewClient(ctx, cfg.GCPProjectID)
		if err != nil {
			slog.Error("Failed to initialize GCP Pub/Sub client", "subscriber", name, "error", err)
			goto Backoff
		}
		slog.Info("GCP Pub/Sub client initialized successfully", "subscriber", name)

		delay = baseDelay

		err = startFn(pubsubClient)

		pubsubClient.Close()

		if ctx.Err() != nil {
			return
		}

		if err != nil {
			slog.Error("Subscriber terminated unexpectedly", "subscriber", name, "error", err)
		} else {
			slog.Warn("Subscriber stopped without error", "subscriber", name)
		}

	Backoff:
		jitter := time.Duration(rand.Int63n(int64(delay/5) + 1))
		sleepFor := delay + jitter

		slog.Info("Retrying connection", "subscriber", name, "retry_in", sleepFor)

		select {
		case <-ctx.Done():
			return
		case <-time.After(sleepFor):
			delay *= 2
			if delay > maxDelay {
				delay = maxDelay
			}
		}
	}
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
			Amount:              record.Amount,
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
		WriteTimeout: 5 * time.Second,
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
