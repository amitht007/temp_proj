package db

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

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
	MerchantNotified    bool      `bson:"merchant_notified"     json:"merchant_notified"`    // false → true after webhook 2xx
	CallbackStatus      string    `bson:"callback_status"       json:"callback_status"`      // "" → "200" on success callback
	WalletStatus        string    `bson:"wallet_status"         json:"wallet_status"`         // raw: SUCCESS / FAILED
	PayerVPA            string    `bson:"payer_vpa"             json:"payer_vpa"`
	SettlementStatus    bool      `bson:"settlement_status"     json:"settlement_status"`
	SettlementAmountF   float64   `bson:"settlement_amount_f"   json:"settlement_amount_f"`
	FeeF                float64   `bson:"fee_f"                 json:"fee_f"`
	FeeGstF             float64   `bson:"fee_gst_f"             json:"fee_gst_f"`
	SurchargeF          float64   `bson:"surcharge_f"           json:"surcharge_f"`
	SurchargeGstF       float64   `bson:"surcharge_gst_f"       json:"surcharge_gst_f"`
	RefundAmountF       float64   `bson:"refund_amount_f"       json:"refund_amount_f"`
	CreatedAt           time.Time  `bson:"created_at"            json:"created_at"`
	UpdatedAt           time.Time  `bson:"updated_at"            json:"updated_at"`
	LastRetryAt         *time.Time `bson:"last_retry_at"         json:"last_retry_at,omitempty"` // set by sweeper on each re-fire attempt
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
	mgo  *Client // webhook-dispatcher's own DB (transactions collection)
	onb  *Client // onboarding DB (merchants collection — read-only)
	cass *CassandraClient
)

// Init bootstraps the webhook-dispatcher's own MongoDB connection (transactions).
func Init(ctx context.Context, secretResourceName string, certPrefix string, database string) error {
	secret, err := FetchMongoSecret(ctx, secretResourceName)
	if err != nil {
		return fmt.Errorf("db.Init: %w", err)
	}

	mongoClient, err := BuildMongoClientFromSecret(ctx, secret, "db.Init", certPrefix)
	if err != nil {
		return fmt.Errorf("db.Init: %w", err)
	}

	databaseHandle := mongoClient.Database(database)
	slog.Info("db.Init: MongoDB connected successfully", "database", database, "replica_set", secret.ReplSet)

	mgo = &Client{
		mongo:        mongoClient,
		database:     database,
		merchants:    databaseHandle.Collection(ColMerchants),
		transactions: databaseHandle.Collection(ColTransactions),
	}
	return nil
}

// InitOnboarding bootstraps a read-only connection to the onboarding MongoDB
// (used to look up merchant walletId and webhook_url from the merchants collection).
func InitOnboarding(ctx context.Context, secretResourceName string, database string) error {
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

	databaseHandle := mongoClient.Database(database)
	slog.Info("db.InitOnboarding: MongoDB connected successfully", "database", database, "replica_set", secret.ReplSet)

	onb = &Client{
		mongo:     mongoClient,
		database:  database,
		merchants: databaseHandle.Collection(ColMerchants),
	}
	return nil
}

// Close disconnects all MongoDB clients cleanly on shutdown.
func Close(ctx context.Context) {
	if mgo != nil {
		if err := mgo.mongo.Disconnect(ctx); err != nil {
			slog.Error("db.Close: MongoDB disconnect error", "error", err)
		} else {
			slog.Info("db.Close: transactions MongoDB connection closed")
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
// Only fetches walletId and webhook_url — everything else comes from the Pub/Sub event.
func FetchMerchantDetails(ctx context.Context, merchantID string) (MerchantDetails, error) {
	slog.Info("[STEP 2] Querying merchants collection", "merchant_id", merchantID)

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

	return details, nil
}

// GetTransaction fetches a transaction record by txn_id. Used for idempotency checks.
func GetTransaction(ctx context.Context, txnID string) (*TransactionRecord, error) {
	filter := bson.M{"txn_id": txnID}
	var record TransactionRecord
	if err := mgo.transactions.FindOne(ctx, filter).Decode(&record); err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		return nil, fmt.Errorf("db: GetTransaction failed for txn_id=%s: %w", txnID, err)
	}
	return &record, nil
}

// SaveTransaction inserts a new transaction record into Mongo (idempotent via $setOnInsert).
// Returns (true, nil) if it was newly inserted, or (false, nil) if it already existed.
// Data sourcing:
//   - walletId          → from merchants DB (details.WalletID)
//   - user_id, rrn, reference_no, wallet_transaction_id → from Pub/Sub event directly
func SaveTransaction(ctx context.Context, event dispatcher.PaymentEvent, details MerchantDetails) (bool, error) {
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
		SettlementAmountF:   dispatcher.SafeFloat64(event.SettlementAmountF),
		FeeF:                dispatcher.SafeFloat64(event.FeeF),
		FeeGstF:             dispatcher.SafeFloat64(event.FeeGstF),
		SurchargeF:          dispatcher.SafeFloat64(event.SurchargeF),
		SurchargeGstF:       dispatcher.SafeFloat64(event.SurchargeGstF),
		RefundAmountF:       dispatcher.SafeFloat64(event.RefundAmountF),
		CreatedAt:           now,
		UpdatedAt:           now,
	}

	filter := bson.M{"txn_id": event.ID}
	update := bson.M{"$setOnInsert": record}
	opts := options.Update().SetUpsert(true)

	res, err := mgo.transactions.UpdateOne(ctx, filter, update, opts)
	if err != nil {
		slog.Error("[STEP 3] SaveTransaction (Mongo) failed", "step", 3, "txn_id", event.ID, "error", err)
		return false, fmt.Errorf("db: SaveTransaction (Mongo) failed for txn_id=%s: %w", event.ID, err)
	}

	isNew := res.UpsertedCount > 0
	if isNew {
		recordJSON, _ := json.Marshal(record)
		slog.Info("[STEP 3] NEW record inserted into MongoDB",
			"step", 3,
			"txn_id", event.ID,
			"is_new", true,
			"record", string(recordJSON),
		)
	} else {
		slog.Info("[STEP 3] Record already exists in MongoDB (idempotent replay)",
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
// It ALWAYS inserts into Cassandra regardless of wallet status.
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

	// 1. Update MongoDB with callback result and fetch the merged record atomically
	filter := bson.M{"txn_id": cb.TxnID}
	update := bson.M{
		"$set": bson.M{
			"wallet_transaction_id": walletTxnIDStr,
			"wallet_status":         cb.WalletStatus,
			"callback_status":       callbackStatus,
			"message":               cb.WalletStatusDesc,
			"updated_at":            now,
		},
	}
	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)

	var record TransactionRecord
	err := mgo.transactions.FindOneAndUpdate(ctx, filter, update, opts).Decode(&record)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			slog.Warn("[STEP 4.1] txn_id not found in MongoDB", "step", "4.1", "txn_id", cb.TxnID)
			return nil, nil
		}
		return nil, fmt.Errorf("db: UpdateWalletCallback (Mongo) failed for txn_id=%s: %w", cb.TxnID, err)
	}

	slog.Info("[STEP 4.1] MongoDB updated with callback result",
		"step", "4.1",
		"txn_id", cb.TxnID,
		"callback_status", callbackStatus,
		"wallet_txn_id", walletTxnIDStr,
	)

	// 3. ALWAYS insert into Cassandra (regardless of wallet status)
	slog.Info("[STEP 4.1] Inserting into Cassandra (always, regardless of wallet status)",
		"step", "4.1",
		"txn_id", cb.TxnID,
		"wallet_status", cb.WalletStatus,
	)
	if err := InsertTransaction(ctx, record); err != nil {
		slog.Error("[STEP 4.1] Cassandra insert failed (non-fatal)", "step", "4.1", "txn_id", cb.TxnID, "error", err)
	} else {
		slog.Info("[STEP 4.1] Cassandra insert successful", "step", "4.1", "txn_id", cb.TxnID)
	}

	return &record, nil
}

// MarkMerchantNotified sets merchant_notified=true after successful webhook delivery.
// Returns the fully updated TransactionRecord for state reconciliation.
func MarkMerchantNotified(ctx context.Context, txnID string) (*TransactionRecord, error) {
	filter := bson.M{"txn_id": txnID}
	update := bson.M{
		"$set": bson.M{
			"merchant_notified": true,
			"updated_at":        time.Now().UTC(),
		},
	}
	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)

	var record TransactionRecord
	err := mgo.transactions.FindOneAndUpdate(ctx, filter, update, opts).Decode(&record)
	if err != nil {
		return nil, fmt.Errorf("db: MarkMerchantNotified failed for txn_id=%s: %w", txnID, err)
	}
	slog.Info("[STEP 5] merchant_notified marked true", "step", 5, "txn_id", txnID)
	return &record, nil
}

// MarkMerchantNotifiedSkipped sets merchant_notified=true when no webhook URL is configured.
func MarkMerchantNotifiedSkipped(ctx context.Context, txnID string, reason string) error {
	filter := bson.M{"txn_id": txnID}
	update := bson.M{
		"$set": bson.M{
			"merchant_notified":        true,
			"merchant_notified_reason": reason,
			"updated_at":               time.Now().UTC(),
		},
	}
	_, err := mgo.transactions.UpdateOne(ctx, filter, update)
	if err != nil {
		return fmt.Errorf("db: MarkMerchantNotifiedSkipped failed for txn_id=%s: %w", txnID, err)
	}
	return nil
}

// FindStuckTransactions returns transactions where the wallet never posted a callback.
// "Stuck" means: callback_status is still "" and the record is older than olderThan.
// Results are capped at limit to avoid overwhelming the wallet service on a single sweep.
func FindStuckTransactions(ctx context.Context, olderThan time.Duration, limit int) ([]TransactionRecord, error) {
	if mgo == nil {
		return nil, nil // DB not initialised — skip silently
	}

	cutoff := time.Now().UTC().Add(-olderThan)
	filter := bson.M{
		"callback_status": "",
		"created_at":      bson.M{"$lt": cutoff},
	}
	opts := options.Find().
		SetLimit(int64(limit)).
		SetSort(bson.D{{Key: "created_at", Value: 1}}) // oldest first

	cursor, err := mgo.transactions.Find(ctx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("db: FindStuckTransactions query failed: %w", err)
	}
	defer cursor.Close(ctx)

	var records []TransactionRecord
	if err := cursor.All(ctx, &records); err != nil {
		return nil, fmt.Errorf("db: FindStuckTransactions decode failed: %w", err)
	}
	return records, nil
}

// MarkRetryAttempt updates the last_retry_at timestamp for a transaction.
func MarkRetryAttempt(ctx context.Context, txnID string) error {
	if mgo == nil {
		return nil
	}
	filter := bson.M{"txn_id": txnID}
	update := bson.M{
		"$set": bson.M{
			"last_retry_at": time.Now().UTC(),
			"updated_at":    time.Now().UTC(),
		},
	}
	_, err := mgo.transactions.UpdateOne(ctx, filter, update)
	if err != nil {
		return fmt.Errorf("db: MarkRetryAttempt failed for txn_id=%s: %w", txnID, err)
	}
	return nil
}
