package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/joho/godotenv"
)

// Config holds the fully-resolved runtime configuration for this service.
type Config struct {
	AppEnv               string
	GCPProjectID           string
	PubSubMerchantSubID    string
	PubSubWalletSubID      string

	InternalWalletURL string
	EncryptionKey     string
	EncryptPayload    bool
	CassandraSS       string
	WalletCallbackURL string
	MongoDBSM         string
	OnboardingDBSM    string
	PubSubPublisherTopicID string

	WebhookMaxConcurrent int
	LogLevel             string
	LogFormat            string

	Endpoints map[string]Endpoint
}

// Endpoint represents an API endpoint configuration.
type Endpoint struct {
	Path   string `json:"path"`
	Method string `json:"method"`
}

// envBlock mirrors one environment entry inside config.json.
type envBlock struct {
	GCPProjectID           string `json:"gcp_project_id"`
	PubSubMerchantSubID    string `json:"pubsub_merchant_sub_id"`
	PubSubWalletSubID      string `json:"pubsub_wallet_sub_id"`

	InternalWalletURL string `json:"internal_wallet_url"`
	EncryptionKey     string `json:"encryption_key"`
	CassandraSS       string `json:"cassandra_ss"`
	WalletCallbackURL string `json:"wallet_callback_url"`
	MongoDBSM         string `json:"mongo_db_sm"`
	OnboardingDBSM    string `json:"onboarding_db_sm"`
	PubSubPublisherTopicID string `json:"pubsub_publisher_topic_id"`

	WebhookMaxConcurrent int    `json:"webhook_max_concurrent"`
	LogLevel             string `json:"log_level"`
	LogFormat            string `json:"log_format"`
}

// validEnvironments is the closed set of recognised APP_ENV values.
var validEnvironments = map[string]bool{
	"dev":   true,
	"stage": true,
	"uat":   true,
	"dc":    true,
	"dr":    true,
}

// LoadConfig is the single entry point for configuration.
//
// Resolution order:
//  1. Load .env  →  reads only APP_ENV (and optionally CONFIG_FILE_PATH).
//     Silently skipped when .env does not exist (container / K8s deployments
//     inject APP_ENV via the orchestrator directly).
//  2. Read config/config.json (or CONFIG_FILE_PATH override).
//  3. Extract the block whose key matches APP_ENV.
//  4. Validate required fields, apply defaults for optional ones.
func LoadConfig() *Config {
	// ── Step 1: load .env ────────────────────────────────────────────────
	_ = godotenv.Load()

	appEnv := strings.ToLower(strings.TrimSpace(os.Getenv("APP_ENV")))
	if appEnv == "" {
		panic("APP_ENV is not set. Allowed values: dev | stage | uat | dc | dr")
	}
	if !validEnvironments[appEnv] {
		panic(fmt.Sprintf(
			"APP_ENV=%q is not a recognised environment. Allowed: dev, stage, uat, dc, dr",
			appEnv,
		))
	}

	// ── Step 2: resolve config.json path ─────────────────────────────────
	configPath := os.Getenv("CONFIG_FILE_PATH")
	if configPath == "" {
		configPath = "config/config.json"
	}

	// ── Step 3: read & parse config.json ─────────────────────────────────
	raw, err := os.ReadFile(configPath)
	if err != nil {
		panic(fmt.Sprintf("cannot read config file %q: %v", configPath, err))
	}

	var rawConfig map[string]json.RawMessage
	if err := json.Unmarshal(raw, &rawConfig); err != nil {
		panic(fmt.Sprintf("cannot parse config file %q: %v", configPath, err))
	}

	// ── Step 3.5: parse endpoints ────────────────────────────────────────
	var endpoints map[string]Endpoint
	if epRaw, ok := rawConfig["endpoints"]; ok {
		if err := json.Unmarshal(epRaw, &endpoints); err != nil {
			panic(fmt.Sprintf("cannot parse endpoints in config file: %v", err))
		}
	}

	// ── Step 4: pick the active environment block ─────────────────────────
	envRaw, ok := rawConfig[appEnv]
	if !ok {
		panic(fmt.Sprintf(
			"no configuration block found for environment %q in %s",
			appEnv, configPath,
		))
	}

	var block envBlock
	if err := json.Unmarshal(envRaw, &block); err != nil {
		panic(fmt.Sprintf("cannot parse environment block %q: %v", appEnv, err))
	}

	// ── Step 5: validate required fields ─────────────────────────────────
	if block.GCPProjectID == "" {
		panic(fmt.Sprintf("[%s] gcp_project_id is required in config.json", appEnv))
	}
	if block.PubSubMerchantSubID == "" {
		panic(fmt.Sprintf("[%s] pubsub_merchant_sub_id is required in config.json", appEnv))
	}
	if block.PubSubWalletSubID == "" {
		panic(fmt.Sprintf("[%s] pubsub_wallet_sub_id is required in config.json", appEnv))
	}


	// database_url validation is intentionally skipped — single-tenant mode
	// does not use DB lookup. Re-enable when switching to multi-tenant:
	// if block.DatabaseURL == "" {
	// 	panic(fmt.Sprintf("[%s] database_url is required in config.json", appEnv))
	// }

	// ── Step 6: apply defaults for optional fields ────────────────────────
	if block.WebhookMaxConcurrent <= 0 {
		block.WebhookMaxConcurrent = 10
	}
	if block.LogLevel == "" {
		block.LogLevel = "info"
	}
	if block.LogFormat == "" {
		block.LogFormat = "json"
	}

	encryptPayload := false
	if strings.ToLower(strings.TrimSpace(os.Getenv("ENCRYPT_PAYLOAD"))) == "true" {
		encryptPayload = true
	}

	return &Config{
		AppEnv:                 appEnv,
		GCPProjectID:           block.GCPProjectID,
		PubSubMerchantSubID:    block.PubSubMerchantSubID,
		PubSubWalletSubID:      block.PubSubWalletSubID,
		PubSubPublisherTopicID: block.PubSubPublisherTopicID,
		InternalWalletURL:      block.InternalWalletURL,
		EncryptionKey:          block.EncryptionKey,
		EncryptPayload:         encryptPayload,
		CassandraSS:            block.CassandraSS,
		WalletCallbackURL:      block.WalletCallbackURL,
		MongoDBSM:              block.MongoDBSM,
		OnboardingDBSM:         block.OnboardingDBSM,
		WebhookMaxConcurrent:   block.WebhookMaxConcurrent,
		LogLevel:               block.LogLevel,
		LogFormat:              block.LogFormat,
		Endpoints:              endpoints,
	}
}
