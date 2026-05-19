package utils

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// GeneratePayloadHash generates SHA256 hash of payload and returns it as uppercase hex
func GeneratePayloadHash(payload string) string {
	hasher := sha256.New()
	hasher.Write([]byte(payload))
	return strings.ToUpper(hex.EncodeToString(hasher.Sum(nil)))
}

// GenerateRequestHMAC generates HMAC-SHA256 signature for request
// hmac_string format: method|uri|contentType|accept|traceId|timestamp|payloadHash
// Note: timestamp here is epoch milliseconds
func GenerateRequestHMAC(method, uri, contentType, accept, traceID, timestampMillis, payloadHash, secretKey string) string {
	hmacString := fmt.Sprintf("%s|%s|%s|%s|%s|%s|%s",
		method, uri, contentType, accept, traceID, timestampMillis, payloadHash)

	mac := hmac.New(sha256.New, []byte(secretKey))
	mac.Write([]byte(hmacString))
	return hex.EncodeToString(mac.Sum(nil))
}

// GenerateResponseHMAC generates HMAC-SHA256 signature for response validation
// hmac_string format: status|contentType|traceId|timestamp|responseBodyHash
func GenerateResponseHMAC(status int, contentType, traceID, timestamp, responseBodyHash, secretKey string) string {
	hmacString := fmt.Sprintf("%d|%s|%s|%s|%s",
		status, contentType, traceID, timestamp, responseBodyHash)

	mac := hmac.New(sha256.New, []byte(secretKey))
	mac.Write([]byte(hmacString))
	return hex.EncodeToString(mac.Sum(nil))
}
