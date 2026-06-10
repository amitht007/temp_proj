package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"webhook-dispatcher/config"
	"webhook-dispatcher/controllers"
	"webhook-dispatcher/db"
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

	// ── 4. Initialize Database Connection  ───────────────────────────────
	if cfg.MongoDBSM != "" {
		err := db.Init(ctx, cfg.MongoDBSM, "webhook-dispatcher", "isu_mpurse_db")
		if err != nil {
			slog.Error("Failed to initialize Redis (transient state)", "error", err)
			os.Exit(1)
		}
		slog.Info("Redis (transient state) initialized successfully")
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
	pub, err := controllers.NewPublisher(ctx, cfg.GCPProjectID, cfg.PubSubPublisherTopicID)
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
func startHeartbeatServer(ctx context.Context, cfg *config.Config, pub *controllers.PublisherClient) {
	mux := http.NewServeMux()

	var path, method string
	if ep, ok := cfg.Endpoints["health_check"]; ok {
		path = ep.Path
		method = ep.Method
	}
	if path != "" {
		mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != method {
				http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
				return
			}
			controllers.WithTiming("HealthCheck", controllers.HealthCheck())(w, r)
		})
	} else {
		slog.Warn("health_check endpoint not configured, route not registered")
	}

	// ── 1. Push Handler: Wallet Credit ──
	var pushWalletPath, pushWalletMethod string
	if ep, ok := cfg.Endpoints["push_wallet"]; ok {
		pushWalletPath = ep.Path
		pushWalletMethod = strings.ToUpper(ep.Method)
	}

	if pushWalletPath != "" {
		slog.Info("[PUSH] Wallet credit endpoint registered", "path", pushWalletPath, "method", pushWalletMethod)
		mux.HandleFunc(pushWalletPath, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != pushWalletMethod {
				http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
				return
			}
			controllers.WithTiming("HandleWalletPush", controllers.HandleWalletPush(cfg, pub))(w, r)
		})
	} else {
		slog.Warn("push_wallet endpoint not configured, route not registered")
	}

	// ── 2. Push Handler: Merchant Notify ──
	var pushMerchantPath, pushMerchantMethod string
	if ep, ok := cfg.Endpoints["push_merchant"]; ok {
		pushMerchantPath = ep.Path
		pushMerchantMethod = strings.ToUpper(ep.Method)
	}

	if pushMerchantPath != "" {
		slog.Info("[PUSH] Merchant notify endpoint registered", "path", pushMerchantPath, "method", pushMerchantMethod)
		mux.HandleFunc(pushMerchantPath, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != pushMerchantMethod {
				http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
				return
			}
			controllers.WithTiming("HandleMerchantPush", controllers.HandleMerchantPush(cfg))(w, r)
		})
	} else {
		slog.Warn("push_merchant endpoint not configured, route not registered")
	}

	var cbPath, cbMethod string
	if ep, ok := cfg.Endpoints["callback"]; ok {
		cbPath = ep.Path
		cbMethod = strings.ToUpper(ep.Method)
	}

	if cbPath != "" {
		slog.Info("[CALLBACK API 🔔] Callback endpoint registered", "path", cbPath, "method", cbMethod)
		mux.HandleFunc(cbPath, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != cbMethod {
				slog.Warn("[CALLBACK API 🔔] Rejected due to invalid method", "expected", cbMethod, "got", r.Method)
				http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
				return
			}
			controllers.WithTiming("HandleCallback", controllers.HandleCallback(pub))(w, r)
		})
	} else {
		slog.Warn("callback endpoint not configured, route not registered")
	}

	srv := &http.Server{
		Addr:         ":8080",
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 90 * time.Second,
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
