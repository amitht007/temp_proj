package db

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	json "github.com/goccy/go-json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/dgraph-io/ristretto/v2"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"

	"webhook-dispatcher/dispatcher"
)

// ── Collection names ──────────────────────────────────────────────────────────
const (
	ColMerchants    = "merchants"           // onboarding collection — fetched for wallet info & webhook URL
	ColTransactions = "transactions_status" // audit log for every processed pub/sub message
)

// ── Structs ───────────────────────────────────────────────────────────────────

// MerchantDetails holds the fields we pull from the onboarding 'merchants'
// collection. walletId and user_id are fetched from DB.
// Everything else (rrn, reference_no, etc.) comes from the Pub/Sub event.
type MerchantDetails struct {
	WalletIDRaw interface{} `bson:"walletId"`
	UserIDRaw   interface{} `bson:"user_id"`
	WebhookURL  string      `bson:"webhook_url"`
	AdminName   string      `bson:"adminName"`

	// Populated after decoding
	WalletID int    `bson:"-"`
	UserID   string `bson:"-"`
}

// TransactionRecord is what we insert into the 'transactions_status' collection.
type TransactionRecord struct {
	TxnID               string    `bson:"txn_id"                json:"txn_id"`
	MerchantID          string    `bson:"merchant_id"           json:"merchant_id"`
	RefID               string    `bson:"ref_id"                json:"ref_id"`
	ReferenceNo         string    `bson:"reference_no"          json:"reference_no"`
	ConnectorCode       string    `bson:"connector_code"        json:"connector_code"`
	PaymentHubStatus    string    `bson:"payment_hub_status"    json:"payment_hub_status"` // "success" from event
	Amount              string    `bson:"amount"                json:"amount"`
	Currency            string    `bson:"currency"              json:"currency"`
	WalletID            int       `bson:"walletid"              json:"walletid"` // from merchants DB
	UserID              string    `bson:"userid"                json:"userid"`   // from Pub/Sub event
	WebhookURL          string    `bson:"webhook_url"           json:"webhook_url"`
	WalletTransactionID string    `bson:"wallet_transaction_id" json:"wallet_transaction_id"` // from Pub/Sub event
	Message             string    `bson:"message"               json:"message"`
	RRN                 string    `bson:"rrn"                   json:"rrn"`               // from Pub/Sub event
	MerchantNotified    bool      `bson:"merchant_notified"     json:"merchant_notified"` // false → true after webhook 2xx
	CallbackStatus      string    `bson:"callback_status"       json:"callback_status"`   // "" → "200" on success callback
	WalletStatus        string    `bson:"wallet_status"         json:"wallet_status"`     // raw: SUCCESS / FAILED
	PayerVPA            string    `bson:"payer_vpa"             json:"payer_vpa"`
	SettlementStatus    bool      `bson:"settlement_status"     json:"settlement_status"`
	SettlementAmountF   float64   `bson:"settlement_amount_f"   json:"settlement_amount_f"`
	FeeF                float64   `bson:"fee_f"                 json:"fee_f"`
	FeeGstF             float64   `bson:"fee_gst_f"             json:"fee_gst_f"`
	SurchargeF          float64   `bson:"surcharge_f"           json:"surcharge_f"`
	SurchargeGstF       float64   `bson:"surcharge_gst_f"       json:"surcharge_gst_f"`
	RefundAmountF       float64   `bson:"refund_amount_f"       json:"refund_amount_f"`
	CreatedAt           time.Time `bson:"created_at"            json:"created_at"`
	UpdatedAt           time.Time `bson:"updated_at"            json:"updated_at"`
}

// ── DB Client ─────────────────────────────────────────────────────────────────

// Client wraps the mongo.Client and holds collection handles ready for use.
type Client struct {
	mongo        *mongo.Client
	database     string
	merchants    *mongo.Collection
	transactions *mongo.Collection
}

// ── Global DB handles ─────────────────────────────────────────────────────────

var (
	rdb  redis.UniversalClient // Redis client for transient transactions state
	onb  *Client               // onboarding DB (merchants collection — read-only)
	cass *CassandraClient
)

// ── Merchant In-Process Cache (Ristretto W-TinyLFU) ──────────────────────────
//
// Ristretto uses the W-TinyLFU eviction policy which is ideal for payment
// workloads: merchant traffic is Pareto-distributed (a small number of
// high-volume merchants drive the majority of transactions). W-TinyLFU
// naturally keeps high-frequency merchants pinned in cache and evicts
// dormant ones, giving a higher hit rate than plain LRU.
//
// Cache configuration:
//   - MaxCost 10 000 → up to 10 000 merchant entries (cost = 1 per entry)
//   - NumCounters 100 000 → Ristretto recommendation: 10× MaxCost
//   - TTL 5 minutes → ensures webhook_url changes propagate within 5 min
//
// Memory budget: only the 10 000 most-active merchants live in RAM at any
// moment. 10 000 × ~250 bytes ≈ 2.5 MB — negligible.
const merchantCacheTTL = 5 * time.Minute

var merchantCache *ristretto.Cache[string, MerchantDetails]

func init() {
	var err error
	merchantCache, err = ristretto.NewCache[string, MerchantDetails](&ristretto.Config[string, MerchantDetails]{
		NumCounters: 100_000, // track frequency of up to 100K keys (10× MaxCost)
		MaxCost:     10_000,  // max 10 000 entries in cache (cost = 1 per entry)
		BufferItems: 64,      // keys per Get buffer — Ristretto default
	})
	if err != nil {
		panic(fmt.Sprintf("[CACHE] failed to initialise merchant Ristretto cache: %v", err))
	}
	slog.Info("[CACHE] Merchant Ristretto cache initialised", "max_entries", 10_000, "ttl", merchantCacheTTL)
}

// redisSecret mirrors the JSON stored in GCP Secret Manager for Redis.
// Field names match the Rust equivalent exactly:
//
//	{ "ip": "...", "port": "6379", "username": "...", "password": "...",
//	  "ca": "<PEM>", "tls": "<PEM client cert>", "key": "<PEM client key>" }
type redisSecret struct {
	IP       string `json:"ip"`
	Port     string `json:"port"`
	Username string `json:"username"`
	Password string `json:"password"`
	CA       string `json:"ca"`  // PEM — CA cert
	TLS      string `json:"tls"` // PEM — client cert
	Key      string `json:"key"` // PEM — client private key
}

// Init bootstraps the webhook-dispatcher's own Redis connection (transient state).
// Mirrors the Rust build_client() approach:
//   - Fetches a single SM secret JSON containing ip, port, username, password,
//     ca (PEM), tls (PEM client cert), key (PEM client key).
//   - Builds an mTLS config directly from the PEM strings in memory — no cert files.
//   - Uses UniversalClient so it works on both standalone and cluster Redis.
//
//
// The certPrefix and database params are removed as we connect to Redis.
func Init(ctx context.Context, secretResourceName string) error {
	slog.Info("[Redis] Fetching TLS credentials from Secret Manager", "secret", secretResourceName)

	raw, err := FetchGCPSecretRaw(ctx, secretResourceName)
	if err != nil {
		return fmt.Errorf("db.Init(Redis): SM fetch failed: %w", err)
	}

	var s redisSecret
	if err := json.Unmarshal(raw, &s); err != nil {
		return fmt.Errorf("db.Init(Redis): failed to parse SM secret JSON: %w", err)
	}

	// Resolve host and port
	host := s.IP
	if host == "" {
		host = "127.0.0.1"
	}
	port := s.Port
	if port == "" {
		port = "6379"
	}

	// Support comma-separated IPs (cluster) or a single IP (standalone)
	rawHosts := strings.Split(host, ",")
	var addrs []string
	for _, h := range rawHosts {
		h = strings.TrimSpace(h)
		if h != "" {
			addrs = append(addrs, fmt.Sprintf("%s:%s", h, port))
		}
	}
	if len(addrs) == 0 {
		return fmt.Errorf("db.Init(Redis): no valid Redis addresses found in SM secret")
	}

	// Build TLS from inline PEM strings (no cert files on disk)
	var tlsConfig *tls.Config
	hasTLS := s.CA != "" || s.TLS != ""
	if hasTLS {
		slog.Info("[Redis] Configuring mTLS from SM secret",
			"has_ca", s.CA != "",
			"has_client_cert", s.TLS != "",
			"has_client_key", s.Key != "",
		)

		tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}

		if s.CA != "" {
			caPool := x509.NewCertPool()
			if !caPool.AppendCertsFromPEM([]byte(s.CA)) {
				return fmt.Errorf("db.Init(Redis): failed to parse CA cert PEM from SM secret")
			}
			tlsConfig.RootCAs = caPool
		}

		if s.TLS != "" && s.Key != "" {
			clientCert, err := tls.X509KeyPair([]byte(s.TLS), []byte(s.Key))
			if err != nil {
				return fmt.Errorf("db.Init(Redis): failed to load client cert/key from SM secret: %w", err)
			}
			tlsConfig.Certificates = []tls.Certificate{clientCert}
		}
	} else {
		slog.Warn("[Redis] No TLS certs in SM secret — connecting without TLS")
	}

	opts := &redis.UniversalOptions{
		Addrs:     addrs,
		Username:  s.Username,
		Password:  s.Password,
		TLSConfig: tlsConfig,
	}

	rdb = redis.NewUniversalClient(opts)

	if err := rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("db.Init(Redis): failed to ping Redis: %w", err)
	}

	slog.Info("[Redis] Connected successfully",
		"addrs", addrs,
		"user", s.Username,
		"tls", hasTLS,
	)
	return nil
}

// InitOnboarding bootstraps a read-only connection to the onboarding MongoDB
// (used to look up merchant walletId and webhook_url from the merchants collection).
func InitOnboarding(ctx context.Context, secretResourceName string) error {
	if secretResourceName == "" {
		slog.Warn("db.InitOnboarding: onboarding_db_sm not set, merchant lookups will fail")
		return nil
	}

	secret, err := FetchMongoSecret(ctx, secretResourceName)
	if err != nil {
		return fmt.Errorf("db.InitOnboarding: %w", err)
	}

	mongoClient, err := BuildMongoClientFromSecret(ctx, secret, "db.InitOnboarding", "onboarding")
	if err != nil {
		return fmt.Errorf("db.InitOnboarding: %w", err)
	}

	databaseHandle := mongoClient.Database(secret.DbName)
	slog.Info("db.InitOnboarding: MongoDB connected successfully", "database", secret.DbName, "replica_set", secret.ReplSet)

	onb = &Client{
		mongo:     mongoClient,
		database:  secret.DbName,
		merchants: databaseHandle.Collection(ColMerchants),
	}
	return nil
}

// Close disconnects all DB clients cleanly on shutdown.
func Close(ctx context.Context) {
	if rdb != nil {
		if err := rdb.Close(); err != nil {
			slog.Error("db.Close: Redis disconnect error", "error", err)
		} else {
			slog.Info("db.Close: Redis connection closed")
		}
	}
	if onb != nil {
		if err := onb.mongo.Disconnect(ctx); err != nil {
			slog.Error("db.Close: onboarding MongoDB disconnect error", "error", err)
		} else {
			slog.Info("db.Close: onboarding MongoDB connection closed")
		}
	}
	if cass != nil {
		cass.Close()
	}
}

// ── Business Logic ────────────────────────────────────────────────────────────

// FetchMerchantDetails queries the onboarding 'merchants' collection by merchant_id.
// Only fetches walletId, user_id, and webhook_url — everything else comes from the Pub/Sub event.
//
// Results are cached via Ristretto (W-TinyLFU, 5-min TTL). On a cache hit the
// function returns immediately without touching MongoDB. On a miss it falls
// through to MongoDB and writes the resolved result back to the cache.
func FetchMerchantDetails(ctx context.Context, merchantID string) (MerchantDetails, error) {
	// ── 1. Cache read (Ristretto Get — goroutine-safe, ~100ns) ──
	if cached, found := merchantCache.Get(merchantID); found {
		slog.Debug("[STEP 2] Merchant details served from cache", "merchant_id", merchantID)
		return cached, nil
	}

	// ── 2. Cache miss — query MongoDB ──
	slog.Info("[STEP 2] Querying merchants collection (cache miss)", "merchant_id", merchantID)

	if onb == nil {
		slog.Error("[STEP 2] onboarding DB client is nil — was InitOnboarding called?", "merchant_id", merchantID)
		return MerchantDetails{}, fmt.Errorf("onboarding DB not initialized")
	}

	filter := bson.M{"_id": merchantID}

	var details MerchantDetails
	err := onb.merchants.FindOne(ctx, filter).Decode(&details)
	if err == mongo.ErrNoDocuments {
		slog.Warn("[STEP 2] Merchant not found in onboarding collection", "merchant_id", merchantID)
		return MerchantDetails{}, fmt.Errorf("merchant not found: %s", merchantID)
	}
	if err != nil {
		slog.Error("[STEP 2] FetchMerchantDetails query failed", "merchant_id", merchantID, "error", err)
		return MerchantDetails{}, fmt.Errorf("db: FetchMerchantDetails query failed for %s: %w", merchantID, err)
	}

	// ── Parse WalletID into int (handles string, int64, float64 from BSON) ──
	switch v := details.WalletIDRaw.(type) {
	case string:
		details.WalletID, _ = strconv.Atoi(v)
	case int:
		details.WalletID = v
	case int32:
		details.WalletID = int(v)
	case int64:
		details.WalletID = int(v)
	case float64:
		details.WalletID = int(v)
	}

	// ── Parse UserID into string (handles scientific notation e.g. 6.6e+15) ──
	if details.UserIDRaw != nil {
		switch v := details.UserIDRaw.(type) {
		case float64:
			details.UserID = fmt.Sprintf("%.0f", v)
		case int, int32, int64:
			details.UserID = fmt.Sprintf("%d", v)
		case string:
			if strings.Contains(v, "e") || strings.Contains(v, "E") {
				if fv, err := strconv.ParseFloat(v, 64); err == nil {
					details.UserID = fmt.Sprintf("%.0f", fv)
				} else {
					details.UserID = v
				}
			} else {
				details.UserID = v
			}
		default:
			details.UserID = fmt.Sprintf("%v", v)
		}
	}

	slog.Info("[STEP 2] Merchant details fetched successfully",
		"step", 2,
		"merchant_id", merchantID,
		"wallet_id", details.WalletID,
		"user_id", details.UserID,
		"webhook_url", details.WebhookURL,
	)

	// ── 3. Write through to Ristretto cache ──
	// Cost = 1 per entry. SetWithTTL automatically evicts the entry after
	// merchantCacheTTL so stale webhook_url values cannot persist indefinitely.
	merchantCache.SetWithTTL(merchantID, details, 1, merchantCacheTTL)

	return details, nil
}


// SaveTransaction inserts a new transaction record into Redis.
// Fee API is called BEFORE this function so the complete record (including fee) is written.
func SaveTransaction(ctx context.Context, event dispatcher.PaymentEvent, details MerchantDetails, feeF float64, settlementAmountF float64) (bool, error) {
	slog.Info("[STEP 3] SaveTransaction called", "step", 3, "txn_id", event.ID)

	now := time.Now().UTC()

	record := TransactionRecord{
		TxnID:               event.ID,
		MerchantID:          event.MerchantID,
		RefID:               event.RefID,
		ReferenceNo:         dispatcher.SafeString(event.ReferenceNo), // from Pub/Sub event
		ConnectorCode:       event.ConnectorCode,
		PaymentHubStatus:    event.Status,         // "success" from event
		Amount:              string(event.Amount), // FlexibleString → string
		Currency:            event.Currency,
		WalletID:            details.WalletID,                  // from merchants DB
		UserID:              details.UserID,                    // from merchants DB (scientific notation safe)
		WebhookURL:          details.WebhookURL,                // from merchants DB
		WalletTransactionID: string(event.WalletTransactionID), // from Pub/Sub event
		Message:             dispatcher.SafeString(event.Message),
		RRN:                 dispatcher.SafeString(event.RRN), // from Pub/Sub event
		MerchantNotified:    false,
		CallbackStatus:      "",
		PayerVPA:            dispatcher.SafeString(event.PayerVPA),
		SettlementStatus:    dispatcher.SafeBool(event.SettlementStatus),
		SettlementAmountF:   settlementAmountF,
		FeeF:                feeF,
		FeeGstF:             dispatcher.SafeFloat64(event.FeeGstF),
		SurchargeF:          dispatcher.SafeFloat64(event.SurchargeF),
		SurchargeGstF:       dispatcher.SafeFloat64(event.SurchargeGstF),
		RefundAmountF:       dispatcher.SafeFloat64(event.RefundAmountF),
		CreatedAt:           now,
		UpdatedAt:           now,
	}

	recordJSON, err := json.Marshal(record)
	if err != nil {
		return false, fmt.Errorf("db: SaveTransaction failed to marshal record: %w", err)
	}

	key := "webhook:txn:" + event.ID
	// SETNX with 7 days TTL for idempotency (matching Pub/Sub message retention)
	isNew, err := rdb.SetNX(ctx, key, string(recordJSON), 7*24*time.Hour).Result()
	if err != nil {
		slog.Error("[STEP 3] SaveTransaction (Redis) failed", "step", 3, "txn_id", event.ID, "error", err)
		return false, fmt.Errorf("db: SaveTransaction (Redis) failed for txn_id=%s: %w", event.ID, err)
	}

	if isNew {
		slog.Info("[STEP 3] NEW record inserted into Redis",
			"step", 3,
			"txn_id", event.ID,
			"is_new", true,
		)
		
		// ── Write initial state to Cassandra as a fallback (Async) ──
		go func(rec TransactionRecord) {
			bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := InsertTransaction(bgCtx, rec); err != nil {
				slog.Error("[STEP 3] [DB 💾] Cassandra initial insert failed (non-fatal)", "txn_id", rec.TxnID, "error", err)
			} else {
				slog.Info("[STEP 3] [DB 💾] Cassandra initial insert successful", "txn_id", rec.TxnID)
			}
		}(record)
	} else {
		slog.Info("[STEP 3] Record already exists in Redis (idempotent replay)",
			"step", 3,
			"txn_id", event.ID,
			"is_new", false,
		)
	}

	return isNew, nil
}

// WalletCallbackPayload is the body received from the wallet service on our callback URL.
type WalletCallbackPayload struct {
	TxnID                  string        `json:"txnid"`
	WalletStatus           string        `json:"walletStatus"`
	WalletStatusDesc       string        `json:"walletStatusDesc"`
	WalletStatusCode       int           `json:"walletStatusCode"`
	WalletTransactionID    FlexibleInt64 `json:"walletTransactionID"`
	ApiWalletTransactionID int64         `json:"apiwalletTransactionID"`
	UserID                 string        `json:"userid"`
}

// FlexibleInt64 handles JSON numbers that may come as string or number.
type FlexibleInt64 int64

func (f *FlexibleInt64) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		*f = 0
		return nil
	}
	// Strip quotes if string
	s := strings.Trim(string(b), "\"")
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		// Try float → int (handles scientific notation)
		fv, ferr := strconv.ParseFloat(s, 64)
		if ferr != nil {
			return ferr
		}
		*f = FlexibleInt64(int64(fv))
		return nil
	}
	*f = FlexibleInt64(v)
	return nil
}

// UpdateWalletCallback is called when the wallet service POSTs back to our /callback endpoint.
// Cassandra is only written on terminal statuses (SUCCESS, COMPLETED, FAILED).
// Returns the full updated TransactionRecord (so the caller can fire the merchant webhook).
func UpdateWalletCallback(ctx context.Context, cb WalletCallbackPayload) (*TransactionRecord, error) {
	slog.Info("[STEP 4.1] Wallet callback received",
		"step", "4.1",
		"txn_id", cb.TxnID,
		"wallet_status", cb.WalletStatus,
		"wallet_txn_id", int64(cb.WalletTransactionID),
	)

	walletTxnIDStr := fmt.Sprintf("%d", int64(cb.WalletTransactionID))
	now := time.Now().UTC()
	callbackStatus := "non_200"
	if cb.WalletStatus == "SUCCESS" || cb.WalletStatus == "COMPLETED" {
		callbackStatus = "200"
	}

	// terminal = final state, no more callbacks expected after this
	isTerminal := cb.WalletStatus == "SUCCESS" ||
		cb.WalletStatus == "COMPLETED" ||
		cb.WalletStatus == "FAILED"

	// 1. Fetch from Redis (Fast Path)
	key := "webhook:txn:" + cb.TxnID
	val, err := rdb.Get(ctx, key).Result()

	var record TransactionRecord
	var fromRedis bool

	if err == redis.Nil {
		slog.Warn("[STEP 4.1] txn_id not found in Redis, falling back to Cassandra", "step", "4.1", "txn_id", cb.TxnID)
		
		cassRecord, cassErr := GetTransaction(ctx, cb.TxnID)
		if cassErr != nil {
			return nil, fmt.Errorf("db: UpdateWalletCallback (Cassandra fallback) failed for txn_id=%s: %w", cb.TxnID, cassErr)
		}
		if cassRecord == nil {
			slog.Warn("[STEP 4.1] txn_id not found in Cassandra either", "step", "4.1", "txn_id", cb.TxnID)
			return nil, nil
		}
		record = *cassRecord
		fromRedis = false
	} else if err != nil {
		return nil, fmt.Errorf("db: UpdateWalletCallback (Redis) read failed for txn_id=%s: %w", cb.TxnID, err)
	} else {
		if err := json.Unmarshal([]byte(val), &record); err != nil {
			return nil, fmt.Errorf("db: UpdateWalletCallback (Redis) unmarshal failed: %w", err)
		}
		fromRedis = true
	}

	record.WalletTransactionID = walletTxnIDStr
	record.WalletStatus = cb.WalletStatus
	record.CallbackStatus = callbackStatus
	record.Message = cb.WalletStatusDesc
	record.UpdatedAt = now

	// 2. Write to storage
	if fromRedis {
		// Happy Path: update Redis
		recordJSON, _ := json.Marshal(record)
		if err := rdb.Set(ctx, key, string(recordJSON), 7*24*time.Hour).Err(); err != nil {
			return nil, fmt.Errorf("db: UpdateWalletCallback (Redis) write failed: %w", err)
		}

		slog.Info("[STEP 4.1] Redis updated with callback result",
			"step", "4.1",
			"txn_id", cb.TxnID,
			"callback_status", callbackStatus,
			"wallet_status", cb.WalletStatus,
			"wallet_txn_id", walletTxnIDStr,
			"is_terminal", isTerminal,
		)

		if isTerminal {
			slog.Info("[STEP 4.1] [DB 💾] Terminal status reached — writing final record to Cassandra",
				"step", "4.1",
				"txn_id", cb.TxnID,
				"wallet_status", cb.WalletStatus,
			)
			if err := InsertTransaction(ctx, record); err != nil {
				slog.Error("[STEP 4.1] [DB 💾] Cassandra insert failed (non-fatal)", "step", "4.1", "txn_id", cb.TxnID, "error", err)
			} else {
				slog.Info("[STEP 4.1] [DB 💾] Cassandra insert successful — record finalised", "step", "4.1", "txn_id", cb.TxnID)
			}
		} else {
			slog.Info("[STEP 4.1] Non-terminal status — skipping Cassandra write", "step", "4.1", "txn_id", cb.TxnID)
		}
	} else {
		// Fallback Path: Write directly to Cassandra, ignore Redis entirely
		slog.Info("[STEP 4.1] Cassandra fallback triggered — writing directly to Cassandra",
			"step", "4.1",
			"txn_id", cb.TxnID,
			"callback_status", callbackStatus,
			"wallet_status", cb.WalletStatus,
			"wallet_txn_id", walletTxnIDStr,
			"is_terminal", isTerminal,
		)
		if err := InsertTransaction(ctx, record); err != nil {
			slog.Error("[STEP 4.1] [DB 💾] Cassandra fallback insert failed (non-fatal)", "step", "4.1", "txn_id", cb.TxnID, "error", err)
		} else {
			slog.Info("[STEP 4.1] [DB 💾] Cassandra fallback insert successful", "step", "4.1", "txn_id", cb.TxnID)
		}
	}

	return &record, nil
}





// SaveFastTrackFailedTransaction skips Redis completely and writes the failed transaction directly to Cassandra.
func SaveFastTrackFailedTransaction(ctx context.Context, event dispatcher.PaymentEvent, details MerchantDetails, settlementAmountF float64) (*TransactionRecord, error) {
	slog.Info("[FAST-TRACK] SaveFastTrackFailedTransaction called", "txn_id", event.ID)

	now := time.Now().UTC()

	record := TransactionRecord{
		TxnID:               event.ID,
		MerchantID:          event.MerchantID,
		RefID:               event.RefID,
		ReferenceNo:         dispatcher.SafeString(event.ReferenceNo),
		ConnectorCode:       event.ConnectorCode,
		PaymentHubStatus:    event.Status,
		Amount:              string(event.Amount),
		Currency:            event.Currency,
		WalletID:            details.WalletID,
		UserID:              details.UserID,
		WebhookURL:          details.WebhookURL,
		WalletTransactionID: string(event.WalletTransactionID),
		Message: func() string {
			if event.Message != nil && *event.Message != "" {
				return *event.Message
			}
			return "Transaction failed upstream before wallet credit"
		}(),
		RRN:                 dispatcher.SafeString(event.RRN),
		MerchantNotified:    false,
		CallbackStatus:      "non_200",
		WalletStatus:        "FAILED",
		PayerVPA:            dispatcher.SafeString(event.PayerVPA),
		SettlementStatus:    dispatcher.SafeBool(event.SettlementStatus),
		SettlementAmountF:   dispatcher.SafeFloat64(event.SettlementAmountF),
		FeeF:                0,
		FeeGstF:             0,
		SurchargeF:          0,
		SurchargeGstF:       0,
		RefundAmountF:       0,
		CreatedAt:           now,
		UpdatedAt:           now,
	}

	// ── Write final state to Cassandra as a fallback (Async) ──
	go func(rec TransactionRecord) {
		bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := InsertTransaction(bgCtx, rec); err != nil {
			slog.Error("[FAST-TRACK] [DB 💾] Cassandra insert failed (non-fatal)", "txn_id", rec.TxnID, "error", err)
		} else {
			slog.Info("[FAST-TRACK] [DB 💾] Cassandra insert successful", "txn_id", rec.TxnID)
		}
	}(record)

	return &record, nil
}

