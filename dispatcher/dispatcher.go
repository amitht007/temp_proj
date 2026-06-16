package dispatcher

import (
	"bytes"
	"context"
	json "github.com/goccy/go-json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// httpClient is a package-level client shared across all dispatch calls.
// The custom Transport is tuned for high-throughput single-host delivery:
//   - MaxIdleConnsPerHost=100 keeps 100 TCP connections warm to the same host,
//     eliminating handshake overhead on every request.
//   - DisableCompression=true skips gzip negotiation (JSON payloads are small;
//     the CPU cost of compression outweighs any bandwidth saving at localhost).
var httpClient = &http.Client{
	Timeout: 10 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        2000,
		MaxIdleConnsPerHost: 1000,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	},
}

// FlexibleString unmarshals both JSON strings and JSON numbers into a Go string.
type FlexibleString string

func (fs *FlexibleString) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		*fs = ""
		return nil
	}

	var rawStr string
	if b[0] == '"' {
		if err := json.Unmarshal(b, &rawStr); err != nil {
			return err
		}
	} else {
		rawStr = string(b)
	}

	// ── Strip scientific notation if present ──
	if strings.Contains(rawStr, "e") || strings.Contains(rawStr, "E") {
		if fv, err := strconv.ParseFloat(rawStr, 64); err == nil {
			*fs = FlexibleString(fmt.Sprintf("%.0f", fv))
			return nil
		}
	}

	*fs = FlexibleString(rawStr)
	return nil
}

// PaymentEvent is the incoming event deserialized from a Pub/Sub message.
type PaymentEvent struct {
	ID                  string         `json:"id"`
	MerchantID          string         `json:"merchant_id"`
	ConnectorCode       string         `json:"connector_code"`
	ReferenceNo         *string        `json:"reference_no"`
	Amount              FlexibleString `json:"amount"`
	Currency            string         `json:"currency"`
	Status              string         `json:"status"`
	CreatedAt           string         `json:"created_at"`
	UpdatedAt           string         `json:"updated_at"`
	Message             *string        `json:"message"`
	RefID               string         `json:"ref_id"`
	RRN                 *string        `json:"rrn"`
	UserID              FlexibleString `json:"user_id"`               // Notice: new payload uses "userid"
	WalletID            FlexibleString `json:"wallet_id"`             // Notice: new payload uses "walletid"
	WalletTransactionID FlexibleString `json:"wallet_transaction_id"` // Notice: new payload uses "walletTransactionID"
	PayerVPA            *string        `json:"payer_vpa"`
	Category            string         `json:"category"`
	TxnType             string         `json:"txn_type"`
	SettlementStatus    *bool          `json:"settlement_status"`
	SettlementAmountF   *float64       `json:"settlement_amount"`
	FeeF                *float64       `json:"fee_f"`
	FeeGstF             *float64       `json:"fee_gst_f"`
	SurchargeF          *float64       `json:"surcharge_f"`
	SurchargeGstF       *float64       `json:"surcharge_gst_f"`
	RefundAmountF       *float64       `json:"refund_amount_f"`
}

// WebhookPayload is the original data structure. Now used as the inner plaintext.
type WebhookPayload struct {
	Event     string `json:"event"`
	TxnID     string `json:"txn_id"`
	OrderID   string `json:"order_id"`
	Status    string `json:"status"`
	Amount    string `json:"amount"`
	Currency  string `json:"currency"`
	Connector string `json:"connector"`
	Timestamp string `json:"timestamp"`
}

// SafeString dereferences a string pointer safely.
func SafeString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// SafeBool dereferences a bool pointer safely.
func SafeBool(b *bool) bool {
	if b == nil {
		return false
	}
	return *b
}

// SafeFloat64 dereferences a float64 pointer safely.
func SafeFloat64(f *float64) float64 {
	if f == nil {
		return 0
	}
	return *f
}

// EncryptedPayload is what actually gets sent.
type EncryptedPayload struct {
	RequestData string `json:"RequestData"`
}

// send request to the merchant webhook for notification
// DispatchWebhook maps event → WebhookPayload, conditionally encrypts it, and POSTs it.
// Returns (shouldRetry, error).
func DispatchWebhook(ctx context.Context, plaintextPayload WebhookPayload, webhookURL string, merchantID string, encryptionKey string, encryptPayload bool) (bool, error) {
	start := time.Now()

	// ── 1. Parse domain & URI ──
	domain := parseDomain(webhookURL)
	u, err := url.Parse(webhookURL)
	if err != nil {
		return false, fmt.Errorf("invalid webhook url: %w", err)
	}
	uri := u.Path
	_ = uri // unused

	// ── 2. Marshal payload ────────────────────────────────────────────────
	plaintextBytes, err := json.Marshal(plaintextPayload)
	if err != nil {
		return false, fmt.Errorf("marshal webhook payload: %w", err)
	}

	slog.Info("[MERCHANT OPS 🛍️] [STEP 5] Plaintext payload built",
		"step", 5,
		"txn_id", plaintextPayload.TxnID,
		"merchant_id", merchantID,
		"webhook_url", webhookURL,
		"payload", string(plaintextBytes),
	)

	// ── 3. (Encryption Removed) ────────────────────────────
	body := plaintextBytes
	slog.Info("[MERCHANT OPS 🛍️] [STEP 5] Payload not encrypted (encryption removed)", "step", 5, "txn_id", plaintextPayload.TxnID)

	slog.Info("[MERCHANT OPS 🛍️] [STEP 5] Final HTTP body to send", "step", 5, "txn_id", plaintextPayload.TxnID, "body", string(body))

	// ── 4. Build the HTTP request ────────────────────────────────────────
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhookURL, bytes.NewReader(body))
	if err != nil {
		return false, fmt.Errorf("build http request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	// // Set business logic identifiers
	// req.Header.Set("transactionid", plaintextPayload.TxnID)
	// req.Header.Set("orderId", plaintextPayload.OrderID)
	// req.Header.Set("merchantId", merchantID)
	// req.Header.Set("authcTxnId", plaintextPayload.TxnID)

	// // ── 5. Execute the request ───────────────────────────────────────────

	// Log the cURL format for debugging our dispatch to the merchant
	curlCmd := fmt.Sprintf("curl -X POST '%s' -H 'Content-Type: application/json' -H 'Accept: application/json' -H 'transactionid: %s' -H 'orderId: %s' -H 'merchantId: %s' -H 'authcTxnId: %s' -d '%s'",
		webhookURL, plaintextPayload.TxnID, plaintextPayload.OrderID, merchantID, plaintextPayload.TxnID, string(body))
	slog.Info("[MERCHANT OPS 🛍️] [STEP 5] Firing webhook to merchant cURL", "step", 5, "txn_id", plaintextPayload.TxnID, "curl", curlCmd)

	resp, err := httpClient.Do(req)
	durationMS := time.Since(start).Milliseconds()

	if err != nil {
		slog.Error("[MERCHANT OPS 🛍️] webhook delivery failed", "error", err)
		return true, fmt.Errorf("http post to %s: %w", domain, err)
	}
	// Drain and close the body so the TCP connection is returned to the pool.
	// Without draining, HTTP/1.1 keep-alive is broken and every call opens a
	// new TCP connection.
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	// ── 6. Evaluate HTTP status ──────────────────────────────────────────
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		slog.Info("[MERCHANT OPS 🛍️] webhook delivered",
			"merchant_id", merchantID,
			"txn_id", plaintextPayload.TxnID,
			"order_id", plaintextPayload.OrderID,
			"status", plaintextPayload.Status,
			"webhook_domain", domain,
			"http_status", resp.StatusCode,
			"result", "delivered",
			"duration_ms", durationMS,
		)
		return false, nil
	}

	slog.Error("[MERCHANT OPS 🛍️] webhook delivery returned non-200 status",
		"merchant_id", merchantID,
		"txn_id", plaintextPayload.TxnID,
		"order_id", plaintextPayload.OrderID,
		"status", plaintextPayload.Status,
		"webhook_domain", domain,
		"http_status", resp.StatusCode,
	)

	// 4xx client errors (except 400 Bad Request and 429 Too Many Requests) shouldn't be retried.
	// 404 Not Found is also non-retryable (shouldRetry = false).
	if resp.StatusCode >= 401 && resp.StatusCode < 500 && resp.StatusCode != 429 {
		return false, fmt.Errorf("webhook returned client error: %d", resp.StatusCode)
	}

	// 5xx, 400, and 429 should be retried
	return true, fmt.Errorf("webhook returned retryable error: %d", resp.StatusCode)
}

// parseDomain safely extracts only the host from rawURL for log-safe output.
// Returns "unknown" if the URL cannot be parsed or has no host component.
func parseDomain(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return "unknown"
	}
	return u.Host
}

// ── Fee Management Logic ──────────────────────────────────────────────

type FeeMgmtRequest struct {
	TxnID       string  `json:"txn_id"`
	Amount      float64 `json:"amount"`
	MID         string  `json:"mid"`
	Category    string  `json:"category"`
	ProgramName string  `json:"program_name"`
	AdminName   string  `json:"admin_name"`
	Status      string  `json:"status"`
	TxnType     string  `json:"txn_type"`
}

type FeeMgmtResponse struct {
	Status        string  `json:"status"`
	StatusDesc    string  `json:"statusDesc"`
	Fees          float64 `json:"fees"`
	FeesOperation string  `json:"operation"`
}

// FetchApplicableFeesRequest is the payload for the fetchApplicableFees pre-call.
type FetchApplicableFeesRequest struct {
	TxnID      string   `json:"txn_id"`
	MID        string   `json:"mid"`
	ProgramIDs []string `json:"program_ids"`
	Amount     float64  `json:"amount"`
}

// fireAndForgetFetchFees calls the fetchApplicableFees endpoint synchronously
// but ignores the response. It is a best-effort pre-call before InsertTxNFeeReport.
// func fireAndForgetFetchFees(feetriggerUrl string, txnID string, merchantID string, amount float64) {

// 	reqPayload := FetchApplicableFeesRequest{
// 		TxnID:      txnID,
// 		MID:        merchantID,
// 		ProgramIDs: []string{"2"}, // hardcoded as per business requirement
// 		Amount:     amount,
// 	}

// 	body, err := json.Marshal(reqPayload)
// 	if err != nil {
// 		slog.Warn("[WALLET OPS 💸] [FEE] fetchApplicableFees: failed to marshal request", "txn_id", txnID, "error", err)
// 		return
// 	}

// 	curlCmd := fmt.Sprintf("curl --location '%s' -H 'Content-Type: application/json' -d '%s'", feetriggerUrl, string(body))
// 	slog.Info("[WALLET OPS 💸] [FEE] Firing fetchApplicableFees (fire-and-forget)", "txn_id", txnID, "curl", curlCmd)

// 	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, feetriggerUrl, bytes.NewReader(body))
// 	if err != nil {
// 		slog.Warn("[WALLET OPS 💸] [FEE] fetchApplicableFees: failed to build request", "txn_id", txnID, "error", err)
// 		return
// 	}
// 	req.Header.Set("Content-Type", "application/json")

// 	resp, err := httpClient.Do(req)
// 	if err != nil {
// 		slog.Warn("[WALLET OPS 💸] [FEE] fetchApplicableFees: request failed (ignoring)", "txn_id", txnID, "error", err)
// 		return
// 	}
// 	defer func() {
// 		_, _ = io.Copy(io.Discard, resp.Body)
// 		resp.Body.Close()
// 	}()
// 	slog.Info("[WALLET OPS 💸] [FEE] fetchApplicableFees: response received", "txn_id", txnID, "status", resp.StatusCode)
// }

// SEND REQUEST TO THE FEE MGMT FOR TOTAL FEES
// ApplyFee calls the fee_mgmt API to calculate the final amount to credit the wallet.
func ApplyFee(ctx context.Context, feeMgmtURL string, feetriggerUrl string, originalAmount float64, merchantID, txnID, connectorCode, adminName, status, category, txnType string) (FeeMgmtResponse, float64, error) {
	if feeMgmtURL == "" {
		// If fee URL is empty, just skip and return the original amount safely.
		return FeeMgmtResponse{}, originalAmount, nil
	}
	// feetriggerUrl here

	// Make the synchronous (but ignored) pre-call to fetchApplicableFees
	// fireAndForgetFetchFees(feetriggerUrl, txnID, merchantID, originalAmount)
	// sending the program name here
	reqPayload := FeeMgmtRequest{
		TxnID:       txnID,
		Amount:      originalAmount,
		MID:         merchantID,
		Category:    category,
		ProgramName: connectorCode,
		AdminName:   adminName,
		Status:      status,
		TxnType:     txnType,
	}

	body, err := json.Marshal(reqPayload)
	if err != nil {
		return FeeMgmtResponse{}, 0, fmt.Errorf("marshal fee req failed: %w", err)
	}

	slog.Info("[WALLET OPS 💸] [FEE] Calling fee_mgmt API", "txn_id", txnID, "merchant_id", merchantID, "amount", originalAmount)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, feeMgmtURL, bytes.NewReader(body))
	if err != nil {
		return FeeMgmtResponse{}, 0, fmt.Errorf("build fee req failed: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	// ── Log equivalent cURL command for debugging ──
	curlCmd := fmt.Sprintf("curl --location '%s' -H 'Content-Type: application/json' -d '%s'", feeMgmtURL, string(body))
	slog.Info("[WALLET OPS 💸] [FEE] Firing fee management cURL", "txn_id", txnID, "curl", curlCmd)

	resp, err := httpClient.Do(req)
	if err != nil {
		return FeeMgmtResponse{}, 0, fmt.Errorf("fee api request failed: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	// ── HTTP 3xx: Redirects ──
	// Fee API should never redirect in a microservice context. Treat as permanent failure.
	// ACK → Finalize as FAILED (retrying won't help)
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		slog.Error("[WALLET OPS 💸] [FEE] Fee API returned unexpected redirect", "txn_id", txnID, "status", resp.StatusCode)
		return FeeMgmtResponse{
			Status:     "FAILED",
			StatusDesc: fmt.Sprintf("Fee API returned unexpected redirect: %d", resp.StatusCode),
		}, 0, nil // nil error → controller will ACK + FAIL
	}

	// ── HTTP 4xx: Client/Business Errors ──
	// Fee API explicitly rejected our request (bad merchant, invalid fields, etc.)
	// This is a permanent business decision — retrying won't help.
	// ACK → Finalize as FAILED
	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		errorBody, _ := io.ReadAll(resp.Body)
		slog.Error("[WALLET OPS 💸] [FEE] Fee API rejected request (4xx)", "txn_id", txnID, "status", resp.StatusCode, "response", string(errorBody))

		var failResp FeeMgmtResponse
		if err := json.Unmarshal(errorBody, &failResp); err == nil && failResp.Status != "" {
			return failResp, 0, nil // Parsed business failure → ACK + FAIL
		}
		return FeeMgmtResponse{
			Status:     "FAILED",
			StatusDesc: fmt.Sprintf("Fee API rejected request with status: %d", resp.StatusCode),
		}, 0, nil // nil error → controller will ACK + FAIL
	}

	// ── HTTP 5xx: Fee Service Internal Error ──
	// Fee service itself crashed or had an internal DB error.
	// This is a TRANSIENT error — it might succeed if we retry later.
	// NACK → return a real error so the controller returns 500 to Pub/Sub → Retry
	if resp.StatusCode >= 500 {
		errorBody, _ := io.ReadAll(resp.Body)
		slog.Error("[WALLET OPS 💸] [FEE] Fee API internal server error (5xx) — will retry", "txn_id", txnID, "status", resp.StatusCode, "response", string(errorBody))
		return FeeMgmtResponse{}, 0, fmt.Errorf("fee api internal server error: %d — retrying", resp.StatusCode) // real error → NACK → Retry
	}

	// ── HTTP 2xx: Success range — decode the JSON body ──
	var feeResp FeeMgmtResponse
	if err := json.NewDecoder(resp.Body).Decode(&feeResp); err != nil {
		// Got a 200 but the body is complete garbage — treat as business failure
		slog.Error("[WALLET OPS 💸] [FEE] Failed to decode fee response despite 200 OK", "txn_id", txnID, "error", err)
		return FeeMgmtResponse{
			Status:     "FAILED",
			StatusDesc: "Invalid JSON response from Fee API",
		}, 0, nil // nil error → controller will ACK + FAIL
	}

	if feeResp.Status != "SUCCESS" {
		// Fee service is up, responded 200, but explicitly says it failed (e.g. merchant not found)
		// This is a deliberate business decision → ACK + FAIL
		slog.Warn("[WALLET OPS 💸] [FEE] Fee API returned failed business status", "txn_id", txnID, "status", feeResp.Status, "desc", feeResp.StatusDesc)
		return feeResp, 0, nil // nil error → controller will ACK + FAIL
	}

	slog.Info("[WALLET OPS 💸] [FEE] Received fee breakdown", "txn_id", txnID, "fees", feeResp.Fees, "operation", feeResp.FeesOperation)

	finalAmount := originalAmount
	// operation := strings.ToLower(feeResp.FeesOperation)

	finalAmount = originalAmount + feeResp.Fees
	// if operation == "credit" {
	// 	finalAmount = originalAmount + feeResp.Fees
	// } else if operation == "debit" {
	// 	finalAmount = originalAmount - feeResp.Fees
	// } else {
	// 	// Unknown operation — default to original or throw an error?
	// 	// We'll log a warning and return original if it doesn't match exactly.
	// 	slog.Warn("[WALLET OPS 💸] [FEE] Unknown fee operation, skipping fee logic", "txn_id", txnID, "operation", feeResp.FeesOperation)
	// }

	slog.Info("[WALLET OPS 💸] [FEE] Final amount calculated", "txn_id", txnID, "original", originalAmount, "final", finalAmount)

	return feeResp, finalAmount, nil
}

// SEND REQUEST TO WALLET FOR CREDIT
// ── Wallet Credit Structures & Logic ────────────────────────────────────

type WalletCreditRequest struct {
	WalletID          int     `json:"walletid"`
	Amount            float64 `json:"amount"`
	ApiWalletID       int     `json:"apiwalletid"`
	TxnID             string  `json:"txnid"`
	IsSL              bool    `json:"is_sl"`
	TransactionType   string  `json:"transactionType"`
	UserID            string  `json:"userid"`
	ApiUserID         string  `json:"apiuserid"`
	ContraWalletID    string  `json:"contraWalletId"`
	ContraApiWalletID  string  `json:"contraApiWalletId"`
	CallBackURL        string  `json:"callBackUrl"`
	IsCallbackRequired bool    `json:"isCallbackRequired"`
}

type WalletCreditResponse struct {
	TxnID                  string `json:"txnid"`
	WalletStatus           string `json:"walletStatus"`
	WalletStatusDesc       string `json:"walletStatusDesc"`
	WalletStatusCode       int    `json:"walletStatusCode"`
	WalletTransactionID    int64  `json:"walletTransactionID"`
	ApiWalletTransactionID int64  `json:"apiwalletTransactionID"`
}

// FireWalletCreditDebit makes the outbound HTTP POST to the Wallet Service.
func FireWalletCreditDebit(ctx context.Context, event PaymentEvent, amount float64, walletID int, userID, internalWalletURL, callbackURL string) (*WalletCreditResponse, error) {

	reqPayload := WalletCreditRequest{
		WalletID:          walletID,
		Amount:            amount,
		ApiWalletID:       0,
		TxnID:              event.ID,
		IsSL:               true,
		TransactionType:    event.TxnType,
		UserID:             userID,
		ApiUserID:          "",
		ContraWalletID:     "",
		ContraApiWalletID:  "",
		CallBackURL:        callbackURL,
		IsCallbackRequired: true,
	}

	body, err := json.Marshal(reqPayload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal wallet credit request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, internalWalletURL, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to create wallet credit request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	// ── Log equivalent cURL command for debugging ──
	curlCmd := fmt.Sprintf("curl -X POST '%s' -H 'Content-Type: application/json' -d '%s'", internalWalletURL, string(body))
	slog.Info("[WALLET OPS 💸] Firing wallet credit cURL", "txn_id", event.ID, "curl", curlCmd)

	// Execute request
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("wallet credit HTTP request failed: %w", err)
	}

	// Drain and close body
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusOK {
		var successResp WalletCreditResponse
		if err := json.NewDecoder(resp.Body).Decode(&successResp); err != nil {
			slog.Warn("[WALLET OPS 💸] wallet credit succeeded but failed to parse response", "txn_id", event.ID)
			return nil, nil // Return nil on parsing failure for 200 OK since it's fundamentally a success
		}
		slog.Info("[WALLET OPS 💸] wallet credit request accepted",
			"txn_id", event.ID,
			"wallet_txn_id", successResp.WalletTransactionID,
			"wallet_status", successResp.WalletStatus,
		)
		return &successResp, nil
	}

	// ── Parse 400/500 Business Failure Responses ──
	var failResp WalletCreditResponse
	bodyBytes, _ := io.ReadAll(resp.Body)
	if err := json.Unmarshal(bodyBytes, &failResp); err == nil && failResp.WalletStatus != "" {
		slog.Warn("[WALLET OPS 💸] wallet credit returned synchronous business failure",
			"txn_id", event.ID,
			"status_code", resp.StatusCode,
			"wallet_status", failResp.WalletStatus,
			"wallet_status_desc", failResp.WalletStatusDesc,
		)
		return &failResp, nil // Return parsed response for business logic to handle
	}

	// Raw infrastructure/unparsable error
	return nil, fmt.Errorf("wallet credit returned non-200 status: %d, body: %s", resp.StatusCode, string(bodyBytes))
}
