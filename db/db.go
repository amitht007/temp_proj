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
// collection. All fields needed for wallet credit + webhook dispatch live here.
type MerchantDetails struct {
	WalletIDRaw interface{} `bson:"walletId"`
	UserIDRaw   interface{} `bson:"user_id"`
	WebhookURL  string      `bson:"webhook_url"`

	// These will be populated after decoding
	WalletID int    `bson:"-"`
	UserID   string `bson:"-"`
}

// TransactionRecord is what we insert into the 'transactions' collection
// when a new Pub/Sub message arrives. It combines the raw event fields with
// the merchant-specific data fetched from the DB.
type TransactionRecord struct {
	TxnID               string    `bson:"txn_id"`
	MerchantID          string    `bson:"merchant_id"`
	RefID               string    `bson:"ref_id"`
	ReferenceNo         string    `bson:"reference_no"`
	ConnectorCode       string    `bson:"connector_code"`
	Status              string    `bson:"status"`          // pipeline status: processing | completed | failed
	PaymentStatus       string    `bson:"payment_status"`  // raw status from the event: success | failed | ...
	Amount              string    `bson:"amount"`
	Currency            string    `bson:"currency"`
	WalletID            int       `bson:"walletid"`
	UserID              string    `bson:"userid"`
	WebhookURL          string    `bson:"webhook_url"`
	WalletTransactionID string    `bson:"wallet_transaction_id"`
	Message             string    `bson:"message"`
	RRN                 string    `bson:"rrn"`
	CreatedAt           time.Time `bson:"created_at"`
	UpdatedAt           time.Time `bson:"updated_at"`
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
// (used to look up merchant webhook URLs and wallet IDs from the merchants collection).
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

	// ── DIAGNOSTIC: List all databases this credential can access ─────────
	dbNames, err := mongoClient.ListDatabaseNames(ctx, bson.M{})
	if err != nil {
		slog.Warn("db.InitOnboarding: [DIAGNOSTIC] could not list databases", "error", err)
	} else {
		slog.Info("db.InitOnboarding: [DIAGNOSTIC] accessible databases", "databases", dbNames)
	}

	// ── DIAGNOSTIC: List collections in the target database ───────────────
	collNames, err := databaseHandle.ListCollectionNames(ctx, bson.M{})
	if err != nil {
		slog.Warn("db.InitOnboarding: [DIAGNOSTIC] could not list collections in target database",
			"database", database, "error", err)
	} else {
		slog.Info("db.InitOnboarding: [DIAGNOSTIC] collections in target database",
			"database", database, "collections", collNames)
	}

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
// Uses the dedicated onboarding DB connection (onb) which has read access to the merchants collection.
func FetchMerchantDetails(ctx context.Context, merchantID string) (MerchantDetails, error) {
	slog.Info("[DB] FetchMerchantDetails called", "merchant_id", merchantID)

	if onb == nil {
		slog.Error("[DB] onboarding DB client is nil — was InitOnboarding called?", "merchant_id", merchantID)
		return MerchantDetails{}, fmt.Errorf("onboarding DB not initialized")
	}

	filter := bson.M{"_id": merchantID}
	slog.Info("[DB] Executing FindOne on merchants", "merchant_id", merchantID, "filter", filter)

	var details MerchantDetails
	err := onb.merchants.FindOne(ctx, filter).Decode(&details)
	if err == mongo.ErrNoDocuments {
		slog.Warn("[DB] Merchant not found in onboarding collection", "merchant_id", merchantID)
		return MerchantDetails{}, fmt.Errorf("merchant not found: %s", merchantID)
	}
	if err != nil {
		slog.Error("[DB] FetchMerchantDetails query failed", "merchant_id", merchantID, "error", err)
		return MerchantDetails{}, fmt.Errorf("db: FetchMerchantDetails query failed for %s: %w", merchantID, err)
	}

	// ── Parse WalletID into int ──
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

	// ── Parse UserID into string ──
	if details.UserIDRaw != nil {
		switch v := details.UserIDRaw.(type) {
		case float64:
			details.UserID = fmt.Sprintf("%.0f", v)
		case int, int32, int64:
			details.UserID = fmt.Sprintf("%d", v)
		case string:
			// If it's stored as a string but in scientific notation (e.g. "6.66665654927354e+15")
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

	slog.Info("[DB] FetchMerchantDetails success",
		"merchant_id", merchantID,
		"wallet_id", details.WalletID,
		"user_id", details.UserID,
		"webhook_url", details.WebhookURL,
	)

	return details, nil
}

// SaveTransaction inserts a new transaction record with status "processing" into Mongo and Cassandra.
// Returns (true, nil) if it was newly inserted, or (false, nil) if it already existed (idempotent).
func SaveTransaction(ctx context.Context, event dispatcher.PaymentEvent, details MerchantDetails) (bool, error) {
	slog.Info("db: SaveTransaction", "txn_id", event.ID)

	now := time.Now().UTC()

	record := TransactionRecord{
		TxnID:               event.ID,
		MerchantID:          event.MerchantID,
		RefID:               event.RefID,
		ReferenceNo:         dispatcher.SafeString(event.ReferenceNo),
		ConnectorCode:       event.ConnectorCode,
		Status:              "processing",
		PaymentStatus:       event.Status,
		Amount:              string(event.Amount),
		Currency:            event.Currency,
		WalletID:            details.WalletID,
		UserID:              details.UserID,
		WebhookURL:          details.WebhookURL,
		WalletTransactionID: string(event.WalletTransactionID),
		Message:             dispatcher.SafeString(event.Message),
		RRN:                 dispatcher.SafeString(event.RRN),
		CreatedAt:           now,
		UpdatedAt:           now,
	}

	filter := bson.M{"txn_id": event.ID}
	update := bson.M{
		"$setOnInsert": record,
	}
	opts := options.Update().SetUpsert(true)

	res, err := mgo.transactions.UpdateOne(ctx, filter, update, opts)
	if err != nil {
		slog.Error("[DB] SaveTransaction (Mongo) failed", "txn_id", event.ID, "error", err)
		return false, fmt.Errorf("db: SaveTransaction (Mongo) failed for txn_id=%s: %w", event.ID, err)
	}

	isNew := res.UpsertedCount > 0
	if isNew {
		slog.Info("[DB] SaveTransaction (Mongo) succeeded - NEW RECORD", "txn_id", event.ID)
	} else {
		slog.Info("[DB] SaveTransaction (Mongo) skipped - RECORD ALREADY EXISTS", "txn_id", event.ID)
	}

	// ── Log the entire payload being inserted ──────────────────────────
	recordJSON, _ := json.Marshal(record)
	slog.Info("[DB] PAYLOAD TRACE - Inserting record into DBs", 
		"txn_id", record.TxnID, 
		"record", string(recordJSON),
	)

	// ── Insert into Cassandra ──────────────────────────────────────────
	if err := InsertTransaction(ctx, record); err != nil {
		slog.Error("[DB] SaveTransaction (Cassandra) failed", "txn_id", event.ID, "error", err)
		// Non-fatal right now
	} else {
		slog.Info("[DB] SaveTransaction (Cassandra) succeeded", "txn_id", event.ID)
	}

	return isNew, nil
}

// UpdateTransactionStatus updates the pipeline status field on an existing transaction.
func UpdateTransactionStatus(ctx context.Context, txnID string, status string) error {
	slog.Info("db: UpdateTransactionStatus", "txn_id", txnID, "status", status)

	filter := bson.M{"txn_id": txnID}
	update := bson.M{
		"$set": bson.M{
			"status":     status,
			"updated_at": time.Now().UTC(),
		},
	}

	res, err := mgo.transactions.UpdateOne(ctx, filter, update)
	if err != nil {
		return fmt.Errorf("db: UpdateTransactionStatus (Mongo) failed for txn_id=%s: %w", txnID, err)
	}
	if res.MatchedCount == 0 {
		slog.Warn("db: UpdateTransactionStatus (Mongo) — txn_id not found", "txn_id", txnID)
	}



	return nil
}

// WalletCallbackPayload is the body received from the wallet service on our callback URL.
type WalletCallbackPayload struct {
	TxnID                  string `json:"txnid"`
	WalletStatus           string `json:"walletStatus"`
	WalletStatusDesc       string `json:"walletStatusDesc"`
	WalletStatusCode       int    `json:"walletStatusCode"`
	WalletTransactionID    int64  `json:"walletTransactionID"`
	ApiWalletTransactionID int64  `json:"apiwalletTransactionID"`
}

// UpdateWalletCallback is called when the wallet service POSTs back to our /callback endpoint.
// It:
//  1. Maps walletStatus → a normalised pipeline status ("completed" / "failed" / "pending")
//  2. Updates the MongoDB transaction record with wallet_transaction_id + status
//  3. Fetches the full record and inserts it into Cassandra
func UpdateWalletCallback(ctx context.Context, cb WalletCallbackPayload) error {
	slog.Info("db: UpdateWalletCallback", "txn_id", cb.TxnID, "wallet_status", cb.WalletStatus, "wallet_txn_id", cb.WalletTransactionID)

	// Normalise wallet status → our internal pipeline status
	pipelineStatus := "pending"
	switch cb.WalletStatus {
	case "SUCCESS", "COMPLETED", "INPROGRESS": // Wallet might send INPROGRESS first, SUCCESS later
		// If the status is terminal, mark it so. For now, INPROGRESS doesn't fully complete it,
		// but let's map according to what's logical. 
		pipelineStatus = "processing"
		if cb.WalletStatus == "SUCCESS" || cb.WalletStatus == "COMPLETED" {
			pipelineStatus = "completed"
		}
	case "FAILED", "REVERSED":
		pipelineStatus = "failed"
	}

	now := time.Now().UTC()
	walletTxnIDStr := fmt.Sprintf("%d", cb.WalletTransactionID)

	// 1. Update Mongo
	filter := bson.M{"txn_id": cb.TxnID}
	update := bson.M{
		"$set": bson.M{
			"status":               pipelineStatus,
			"wallet_transaction_id": walletTxnIDStr,
			"message":              cb.WalletStatusDesc,
			"updated_at":           now,
		},
	}
	res, err := mgo.transactions.UpdateOne(ctx, filter, update)
	if err != nil {
		return fmt.Errorf("db: UpdateWalletCallback (Mongo) failed for txn_id=%s: %w", cb.TxnID, err)
	}
	if res.MatchedCount == 0 {
		slog.Warn("db: UpdateWalletCallback — txn_id not found in Mongo", "txn_id", cb.TxnID)
		return nil
	}

	// 2. Fetch the updated record so we can mirror it to Cassandra
	var record TransactionRecord
	if err := mgo.transactions.FindOne(ctx, filter).Decode(&record); err != nil {
		slog.Error("db: UpdateWalletCallback — could not fetch record for Cassandra write", "txn_id", cb.TxnID, "error", err)
		return nil // Mongo already updated; Cassandra failure is non-fatal
	}

	// 3. Insert into Cassandra
	if err := InsertTransaction(ctx, record); err != nil {
		slog.Error("db: UpdateWalletCallback — Cassandra insert failed", "txn_id", cb.TxnID, "error", err)
		// Non-fatal — Mongo is the primary source of truth
	}

	return nil
}
