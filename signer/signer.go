package signer

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

// GenerateSignature computes an HMAC-SHA256 signature over payload using secret
// and returns it as a lowercase hexadecimal string.
//
// This is the canonical signing function used for all outbound webhook requests.
// The caller is responsible for keeping secret out of logs.
func GenerateSignature(payload []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}
