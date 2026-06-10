package db

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"
)

// gcpSecretHTTPClient is a lightweight HTTP client used exclusively for
// GCP Secret Manager API calls. It is separate from the webhook dispatcher
// HTTP client so timeouts and connection pools don't bleed into each other.
var gcpSecretHTTPClient = &http.Client{
	Timeout: 15 * time.Second,
}

// MongoSecret holds the structured fields we expect inside a GCP secret
// that describes a MongoDB replica-set with mTLS authentication.
// The JSON keys must exactly match what is stored in Secret Manager.
type MongoSecret struct {
	Host1   string `json:"host1"`
	Host2   string `json:"host2"`
	Host3   string `json:"host3"`
	ReplSet string `json:"replSet"`
	PEM     string `json:"pem"`
	CA      string `json:"ca"`
	DbName  string `json:"dbName"`
}

// gcpSecretResponse mirrors the relevant fields of the Secret Manager REST response.
type gcpSecretResponse struct {
	Payload struct {
		Data string `json:"data"` // base64-encoded secret value
	} `json:"payload"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// FetchGCPSecretRaw fetches a secret version from GCP Secret Manager and
// returns the raw, base64-decoded byte payload.
func FetchGCPSecretRaw(ctx context.Context, secretResourceName string) ([]byte, error) {
	slog.Info("[GCP-SM] Fetching secret", "resource", secretResourceName)

	token, err := fetchGCEToken(ctx)
	if err != nil {
		return nil, fmt.Errorf("[GCP-SM] failed to get access token: %w", err)
	}

	url := fmt.Sprintf("https://secretmanager.googleapis.com/v1/%s:access", secretResourceName)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("[GCP-SM] failed to build request for %q: %w", secretResourceName, err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+token)

	resp, err := gcpSecretHTTPClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("[GCP-SM] HTTP request failed for %q: %w", secretResourceName, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	var smResp gcpSecretResponse
	if err := json.NewDecoder(resp.Body).Decode(&smResp); err != nil {
		return nil, fmt.Errorf("[GCP-SM] failed to decode response for %q: %w", secretResourceName, err)
	}

	if smResp.Error != nil {
		return nil, fmt.Errorf("[GCP-SM] API error for %q: [%d] %s",
			secretResourceName, smResp.Error.Code, smResp.Error.Message)
	}

	decoded, err := base64.StdEncoding.DecodeString(smResp.Payload.Data)
	if err != nil {
		return nil, fmt.Errorf("[GCP-SM] base64 decode failed for %q: %w", secretResourceName, err)
	}

	return decoded, nil
}

// FetchMongoSecret fetches and parses a MongoSecret.
func FetchMongoSecret(ctx context.Context, secretResourceName string) (MongoSecret, error) {
	decoded, err := FetchGCPSecretRaw(ctx, secretResourceName)
	if err != nil {
		return MongoSecret{}, err
	}
	
	var secret MongoSecret
	if err := json.Unmarshal(decoded, &secret); err != nil {
		return MongoSecret{}, fmt.Errorf("[GCP-SM] JSON parse of MongoSecret %q failed: %w", secretResourceName, err)
	}

	slog.Info("[GCP-SM] Mongo Secret fetched and parsed successfully", "resource", secretResourceName)
	return secret, nil
}

// fetchGCEToken retrieves a short-lived OAuth2 access token from the GCE
// metadata server. When running locally with GOOGLE_APPLICATION_CREDENTIALS
// set, this will use the service account key file via the standard ADC flow.
//
// NOTE: This is a minimal implementation. For production, prefer using
// the "golang.org/x/oauth2/google" package which handles token caching,
// refresh, and the full ADC resolution chain automatically.
func fetchGCEToken(ctx context.Context) (string, error) {
	metaURL := "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, metaURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Metadata-Flavor", "Google")

	resp, err := gcpSecretHTTPClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("metadata server unreachable: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	var tokenResp struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tokenResp); err != nil {
		return "", fmt.Errorf("failed to decode metadata token response: %w", err)
	}
	if tokenResp.AccessToken == "" {
		return "", fmt.Errorf("metadata server returned empty access_token")
	}

	return tokenResp.AccessToken, nil
}
