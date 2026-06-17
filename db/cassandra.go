package db

import (
	"context"
	"crypto/tls"
	"crypto/x509"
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
	IP1      string `json:"ip1"`
	IP2      string `json:"ip2"`
	IP3      string `json:"ip3"`
	Port     int    `json:"port"`
	Username string `json:"username"`
	Password string `json:"password"`
	Keyspace string `json:"keyspace"`
	CA       string `json:"ca"`
	TLS      string `json:"tls"` // client certificate
	Key      string `json:"key"` // client private key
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

	var secret CassandraSecret
	if err := json.Unmarshal(decoded, &secret); err != nil {
		return fmt.Errorf("[CASSANDRA] failed to parse secret JSON: %w", err)
	}

	// 2. Resolve hosts (fall back to ip1, ip2, ip3 if hosts is empty)
	var hosts []string
	if secret.Hosts != "" {
		hosts = strings.Split(secret.Hosts, ",")
	} else {
		if secret.IP1 != "" {
			hosts = append(hosts, secret.IP1)
		}
		if secret.IP2 != "" {
			hosts = append(hosts, secret.IP2)
		}
		if secret.IP3 != "" {
			hosts = append(hosts, secret.IP3)
		}
	}

	if len(hosts) == 0 {
		return fmt.Errorf("[CASSANDRA] no hosts or IPs provided in Cassandra secret")
	}
	// look at the retrial logic for cassandra
	// 3. Connect to Cassandra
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

	// 4. Configure TLS/mTLS if present in the secret
	if secret.CA != "" || secret.TLS != "" {
		tlsConfig := &tls.Config{
			InsecureSkipVerify: true, // typical for internal UAT environments
		}
		if secret.CA != "" {
			caPool := x509.NewCertPool()
			if caPool.AppendCertsFromPEM([]byte(secret.CA)) {
				tlsConfig.RootCAs = caPool
			}
		}
		if secret.TLS != "" && secret.Key != "" {
			cert, err := tls.X509KeyPair([]byte(secret.TLS), []byte(secret.Key))
			if err == nil {
				tlsConfig.Certificates = []tls.Certificate{cert}
			} else {
				slog.Error("[CASSANDRA] failed to load client keypair for Cassandra TLS config", "error", err)
			}
		}
		cluster.SslOpts = &gocql.SslOptions{
			Config: tlsConfig,
		}
	}

	var session *gocql.Session
	maxRetries := 5
	retryDelay := 2 * time.Second

	for i := 0; i < maxRetries; i++ {
		session, err = cluster.CreateSession()
		if err == nil {
			break
		}
		slog.Warn(fmt.Sprintf("[CASSANDRA] Failed to connect, retrying in %s (attempt %d/%d)", retryDelay, i+1, maxRetries), "error", err)
		time.Sleep(retryDelay)
		retryDelay *= 2 // Exponential backoff
	}

	if err != nil {
		return fmt.Errorf("[CASSANDRA] failed to connect after %d attempts: %w", maxRetries, err)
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

// InsertTransaction saves the finalized TransactionRecord into the payments table.
func InsertTransaction(ctx context.Context, record TransactionRecord) error {
	if cass == nil {
		return nil
	}

	slog.Info("[CASSANDRA] Saving finalized transaction", "txn_id", record.TxnID)

	query := `
		INSERT INTO payments (
			id, merchant_id, connector_code, reference_no, ref_id,
			amount, currency, status, wallet_status, message, created_at, updated_at,
			rrn, user_id, wallet_id, wallet_transaction_id, param1, param2,
			payer_vpa, settlement_status, settlement_amount_f,
			fee_f, fee_gst_f, surcharge_f, surcharge_gst_f, refund_amount_f
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`

	amount, _ := strconv.ParseFloat(string(record.Amount), 64)
	walletIDStr := fmt.Sprintf("%d", record.WalletID)

	// ── Log the exact payload being inserted into Cassandra ─────────────
	cassPayload := map[string]interface{}{
		"id":                    record.TxnID,
		"merchant_id":           record.MerchantID,
		"connector_code":        record.ConnectorCode,
		"reference_no":          record.ReferenceNo,
		"ref_id":                record.RefID,
		"amount":                amount,
		"currency":              record.Currency,
		"status":                record.PaymentHubStatus,
		"wallet_status":         record.WalletStatus,
		"message":               record.Message,
		"created_at":            record.CreatedAt,
		"updated_at":            record.UpdatedAt,
		"rrn":                   record.RRN,
		"user_id":               record.UserID,
		"wallet_id":             walletIDStr,
		"wallet_transaction_id": record.WalletTransactionID,
		"param1":                "",
		"param2":                "",
		"payer_vpa":             record.PayerVPA,
		"settlement_status":     record.SettlementStatus,
		"settlement_amount_f":   record.SettlementAmountF,
		"fee_f":                 record.FeeF,
		"fee_gst_f":             record.FeeGstF,
		"surcharge_f":           record.SurchargeF,
		"surcharge_gst_f":       record.SurchargeGstF,
		"refund_amount_f":       record.RefundAmountF,
	}
	cassPayloadBytes, _ := json.Marshal(cassPayload)
	slog.Info("[CASSANDRA] Executing INSERT query", "txn_id", record.TxnID, "query_payload", string(cassPayloadBytes))

	err := cass.session.Query(query,
		record.TxnID,
		record.MerchantID,
		record.ConnectorCode,
		record.ReferenceNo,
		record.RefID,
		amount,
		record.Currency,
		record.PaymentHubStatus,
		record.WalletStatus,
		record.Message,
		record.CreatedAt,
		record.UpdatedAt,
		record.RRN,
		record.UserID,
		walletIDStr,
		record.WalletTransactionID,
		"", // param1
		"", // param2
		record.PayerVPA,
		record.SettlementStatus,
		record.SettlementAmountF,
		record.FeeF,
		record.FeeGstF,
		record.SurchargeF,
		record.SurchargeGstF,
		record.RefundAmountF,
	).WithContext(ctx).Exec()

	if err != nil {
		return fmt.Errorf("[CASSANDRA] query failed for txn_id=%s: %w", record.TxnID, err)
	}

	return nil
}

// GetTransaction retrieves a transaction by ID from the payments table.
func GetTransaction(ctx context.Context, txnID string) (*TransactionRecord, error) {
	if cass == nil {
		return nil, fmt.Errorf("cassandra client not initialized")
	}

	query := `
		SELECT id, merchant_id, connector_code, reference_no, ref_id,
			   amount, currency, status, wallet_status, message, created_at, updated_at,
			   rrn, user_id, wallet_id, wallet_transaction_id, param1, param2,
			   payer_vpa, settlement_status, settlement_amount_f,
			   fee_f, fee_gst_f, surcharge_f, surcharge_gst_f, refund_amount_f
		FROM payments
		WHERE id = ? LIMIT 1
	`

	var record TransactionRecord
	var amountFloat float64
	var walletIDStr string
	var param1, param2 string // captured but not used — kept to align with table schema

	err := cass.session.Query(query, txnID).WithContext(ctx).Scan(
		&record.TxnID,
		&record.MerchantID,
		&record.ConnectorCode,
		&record.ReferenceNo,
		&record.RefID,
		&amountFloat,
		&record.Currency,
		&record.PaymentHubStatus,
		&record.WalletStatus,
		&record.Message,
		&record.CreatedAt,
		&record.UpdatedAt,
		&record.RRN,
		&record.UserID,
		&walletIDStr,
		&record.WalletTransactionID,
		&param1,
		&param2,
		&record.PayerVPA,
		&record.SettlementStatus,
		&record.SettlementAmountF,
		&record.FeeF,
		&record.FeeGstF,
		&record.SurchargeF,
		&record.SurchargeGstF,
		&record.RefundAmountF,
	)

	if err != nil {
		if err == gocql.ErrNotFound {
			return nil, nil // Return nil gracefully if not found
		}
		return nil, fmt.Errorf("[CASSANDRA] GetTransaction query failed for txn_id=%s: %w", txnID, err)
	}

	// Restore string-based fields
	record.Amount = fmt.Sprintf("%.2f", amountFloat)
	if wID, err := strconv.Atoi(walletIDStr); err == nil {
		record.WalletID = wID
	}

	return &record, nil
}
