package dispatcher

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"webhook-dispatcher/signer"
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
		MaxIdleConns:        200,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	},
}

// PaymentEvent is the incoming event deserialized from a Pub/Sub message.
// Field names match the JSON published by super-switch.
type PaymentEvent struct {
	TxnID         string `json:"txn_id"`
	MerchantID    string `json:"merchant_id"`
	RefID         string `json:"ref_id"`
	ReferenceNo   string `json:"reference_no"`
	ConnectorCode string `json:"connector_code"`
	Status        string `json:"status"`
	Amount        string `json:"amount"`
	Currency      string `json:"currency"`
	CreatedAt     string `json:"created_at"`
}

// WebhookPayload is the outgoing JSON body delivered to the merchant endpoint.
// Field mapping: order_id ← ref_id, gateway_ref_no ← reference_no,
// connector ← connector_code, timestamp ← created_at.
type WebhookPayload struct {
	Event        string `json:"event"`
	TxnID        string `json:"txn_id"`
	OrderID      string `json:"order_id"`
	Status       string `json:"status"`
	Amount       string `json:"amount"`
	Currency     string `json:"currency"`
	GatewayRefNo string `json:"gateway_ref_no"`
	Connector    string `json:"connector"`
	Timestamp    string `json:"timestamp"`
}

// Dispatch maps event → WebhookPayload, signs it, and POSTs it to webhookURL.
//
// Security contract:
//   - webhookURL is parsed; only the domain is ever written to logs.
//   - webhookSecret is never logged.
//
// Return semantics:
//   - nil   → HTTP 2xx received; caller should ACK the Pub/Sub message.
//   - error → network failure, timeout, or non-2xx; caller should NACK.
func Dispatch(ctx context.Context, event PaymentEvent, webhookURL string, webhookSecret string) error {
	start := time.Now()

	// ── 1. Parse domain for safe logging (NEVER log full URL or secret) ──
	domain := parseDomain(webhookURL)

	// ── 2. Map incoming event → outgoing payload ─────────────────────────
	evtName := "payment.failed"
	if event.Status == "success" {
		evtName = "payment.success"
	}

	payload := WebhookPayload{
		Event:        evtName,
		TxnID:        event.TxnID,
		OrderID:      event.RefID,        // ref_id → order_id
		Status:       event.Status,
		Amount:       event.Amount,
		Currency:     event.Currency,
		GatewayRefNo: event.ReferenceNo,  // reference_no → gateway_ref_no
		Connector:    event.ConnectorCode, // connector_code → connector
		Timestamp:    event.CreatedAt,     // created_at → timestamp
	}

	body, err := json.Marshal(payload)
	if err != nil {
		// Static struct — this should never happen in practice.
		slog.Error("failed to marshal webhook payload",
			"merchant_id", event.MerchantID,
			"txn_id", event.TxnID,
			"order_id", event.RefID,
			"error", err,
		)
		return fmt.Errorf("marshal webhook payload: %w", err)
	}

	// ── 3. Sign the payload ──────────────────────────────────────────────
	now := time.Now().Unix()
	sig := signer.GenerateSignature(body, webhookSecret)

	// ── 4. Build the HTTP request ────────────────────────────────────────
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhookURL, bytes.NewReader(body))
	if err != nil {
		slog.Error("failed to build http request",
			"merchant_id", event.MerchantID,
			"txn_id", event.TxnID,
			"order_id", event.RefID,
			"webhook_domain", domain,
			"error", err,
		)
		return fmt.Errorf("build http request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-Signature", sig)
	req.Header.Set("X-Timestamp", fmt.Sprintf("%d", now))
	req.Header.Set("X-Txn-Id", event.TxnID)

	// ── 5. Execute the request ───────────────────────────────────────────
	resp, err := httpClient.Do(req)
	durationMS := time.Since(start).Milliseconds()

	if err != nil {
		// Covers timeouts, DNS failures, and all network errors.
		slog.Error("webhook delivery failed",
			"merchant_id", event.MerchantID,
			"txn_id", event.TxnID,
			"order_id", event.RefID,
			"status", event.Status,
			"webhook_domain", domain,
			"result", "failed",
			"duration_ms", durationMS,
			"error", err,
		)
		return fmt.Errorf("http post to %s: %w", domain, err)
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
		slog.Info("webhook delivered",
			"merchant_id", event.MerchantID,
			"txn_id", event.TxnID,
			"order_id", event.RefID,
			"status", event.Status,
			"webhook_domain", domain,
			"http_status", resp.StatusCode,
			"result", "delivered",
			"duration_ms", durationMS,
		)
		return nil
	}

	// Non-2xx → treat as a delivery failure so the caller can NACK.
	slog.Error("merchant returned non-2xx",
		"merchant_id", event.MerchantID,
		"txn_id", event.TxnID,
		"order_id", event.RefID,
		"status", event.Status,
		"webhook_domain", domain,
		"http_status", resp.StatusCode,
		"result", "failed",
		"duration_ms", durationMS,
	)
	return fmt.Errorf("merchant webhook returned HTTP %d", resp.StatusCode)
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
