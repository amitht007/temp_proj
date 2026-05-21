package db

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/gocql/gocql"
)

// CassandraSecret represents the expected JSON structure of the Cassandra
// credentials stored in GCP Secret Manager.
type CassandraSecret struct {
	Hosts    string `json:"hosts"` // comma-separated IP addresses or hostnames
	Port     int    `json:"port"`
	Username string `json:"username"`
	Password string `json:"password"`
	Keyspace string `json:"keyspace"`
}

// UnmarshalJSON custom unmarshals CassandraSecret to handle both int and string port fields.
func (s *CassandraSecret) UnmarshalJSON(data []byte) error {
	type Alias CassandraSecret
	aux := &struct {
		Port interface{} `json:"port"`
		*Alias
	}{
		Alias: (*Alias)(s),
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	switch v := aux.Port.(type) {
	case float64:
		s.Port = int(v)
	case string:
		p, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid port string %q: %w", v, err)
		}
		s.Port = p
	case nil:
		s.Port = 9042 // Default Cassandra port
	default:
		return fmt.Errorf("unexpected type %T for port field", v)
	}
	return nil
}

// CassandraClient wraps the gocql.Session.
type CassandraClient struct {
	session *gocql.Session
}

// InitCassandra fetches the Cassandra secret from GCP Secret Manager,
// parses it, and establishes a connection to the Cassandra cluster.
func InitCassandra(ctx context.Context, secretResourceName string) error {
	if secretResourceName == "" {
		slog.Warn("Cassandra secret resource name is empty, skipping Cassandra init")
		return nil // Return nil gracefully if not configured
	}

	// 1. Fetch secret from GCP SM
	decoded, err := FetchGCPSecretRaw(ctx, secretResourceName)
	if err != nil {
		return fmt.Errorf("[CASSANDRA] failed to fetch secret: %w", err)
	}

	// Extensively log the raw secret
	slog.Info("[CASSANDRA] RETRIEVED RAW SECRET FROM GCP SM", "raw_content", string(decoded))

	var secret CassandraSecret
	if err := json.Unmarshal(decoded, &secret); err != nil {
		return fmt.Errorf("[CASSANDRA] failed to parse secret JSON: %w", err)
	}

	// 2. Connect to Cassandra
	hosts := strings.Split(secret.Hosts, ",")
	cluster := gocql.NewCluster(hosts...)
	cluster.Port = secret.Port
	if secret.Username != "" {
		cluster.Authenticator = gocql.PasswordAuthenticator{
			Username: secret.Username,
			Password: secret.Password,
		}
	}
	cluster.Keyspace = secret.Keyspace
	cluster.Timeout = 10 * time.Second
	cluster.ConnectTimeout = 10 * time.Second

	session, err := cluster.CreateSession()
	if err != nil {
		return fmt.Errorf("[CASSANDRA] failed to connect: %w", err)
	}

	slog.Info("[CASSANDRA] Connected successfully", "keyspace", secret.Keyspace, "hosts", hosts)

	cass = &CassandraClient{
		session: session,
	}
	return nil
}

// Close gracefully closes the Cassandra session.
func (c *CassandraClient) Close() {
	if c.session != nil {
		c.session.Close()
		slog.Info("[CASSANDRA] Session closed")
	}
}

// InsertTransaction saves the finalized TransactionRecord into the isu_mpurse_db.payments table.
func InsertTransaction(ctx context.Context, record TransactionRecord) error {
	if cass == nil {
		return nil
	}

	slog.Info("[CASSANDRA] Saving finalized transaction", "txn_id", record.TxnID)

	query := `
		INSERT INTO isu_mpurse_db.payments (
			id, merchant_id, connector_code, reference_no, ref_id,
			amount, currency, status, message, created_at, updated_at,
			rrn, user_id, wallet_id, wallet_transaction_id, param1, param2
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`

	amount, _ := strconv.ParseFloat(record.Amount, 64)

	err := cass.session.Query(query,
		record.TxnID,
		record.MerchantID,
		record.ConnectorCode,
		record.ReferenceNo,
		record.RefID,
		amount,
		record.Currency,
		record.Status, 
		record.Message,
		record.CreatedAt,
		record.UpdatedAt,
		"", // RRN not saved in mongo record yet?
		record.UserID,
		record.WalletID,
		record.WalletTransactionID,
		"", // param1
		"", // param2
	).WithContext(ctx).Exec()

	if err != nil {
		return fmt.Errorf("[CASSANDRA] query failed for txn_id=%s: %w", record.TxnID, err)
	}

	return nil
}


