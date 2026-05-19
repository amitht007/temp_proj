package utils

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"io"
	"strings"
)

// Encrypt encrypts the payload using AES-256-CBC with PKCS7 padding.
// It returns Base64( IV + CipherText )
func Encrypt(base64Key string, payload string) (string, error) {
	// 1. Decode Base64 key
	key, err := base64.StdEncoding.DecodeString(base64Key)
	if err != nil {
		return "", errors.New("invalid base64 encryption key")
	}

	if len(key) != 32 {
		return "", errors.New("key must be 32 bytes for AES-256")
	}

	// 2. Generate random IV (16 bytes)
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", errors.New("AES cipher initialization failed")
	}

	iv := make([]byte, block.BlockSize())
	if _, err := io.ReadFull(rand.Reader, iv); err != nil {
		return "", err
	}

	// 3. Prepare plaintext with PKCS7 padding
	plaintext := []byte(payload)
	blockSize := block.BlockSize()
	paddingLen := blockSize - (len(plaintext) % blockSize)
	padding := bytes.Repeat([]byte{byte(paddingLen)}, paddingLen)
	plaintext = append(plaintext, padding...)

	// 4. Encrypt
	ciphertext := make([]byte, len(plaintext))
	mode := cipher.NewCBCEncrypter(block, iv)
	mode.CryptBlocks(ciphertext, plaintext)

	// 5. Concatenate IV + CipherText
	result := append(iv, ciphertext...)

	// 6. Base64 encode
	return base64.StdEncoding.EncodeToString(result), nil
}

// Decrypt decrypts Base64( IV + CipherText )
func Decrypt(encryptedB64 string, base64Key string) (string, error) {
	// 1. Decode Base64 input
	data, err := base64.StdEncoding.DecodeString(encryptedB64)
	if err != nil {
		return "", errors.New("invalid base64 encrypted payload")
	}

	if len(data) <= 16 {
		return "", errors.New("encrypted payload too short")
	}

	// 2. Split IV and CipherText
	iv := data[:16]
	ciphertext := data[16:]

	// 3. Decode key
	key, err := base64.StdEncoding.DecodeString(base64Key)
	if err != nil {
		return "", errors.New("invalid base64 encryption key")
	}

	if len(key) != 32 {
		return "", errors.New("key must be 32 bytes for AES-256")
	}

	// 4. Decrypt
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", errors.New("AES cipher initialization failed")
	}

	mode := cipher.NewCBCDecrypter(block, iv)
	plaintext := make([]byte, len(ciphertext))
	mode.CryptBlocks(plaintext, ciphertext)

	// Strip PKCS7 padding
	if len(plaintext) == 0 {
		return "", errors.New("decrypted data is empty")
	}
	paddingLen := int(plaintext[len(plaintext)-1])
	if paddingLen > len(plaintext) || paddingLen > block.BlockSize() {
		return "", errors.New("invalid padding")
	}
	plaintext = plaintext[:len(plaintext)-paddingLen]

	// 5. Remove noise
	return removeNoise(string(plaintext)), nil
}

// removeNoise removes trailing junk after last '}' or ']'
func removeNoise(data string) string {
	lastCurly := strings.LastIndex(data, "}")
	lastSquare := strings.LastIndex(data, "]")
	
	last := lastCurly
	if lastSquare > last {
		last = lastSquare
	}
	
	if last != -1 {
		return data[:last+1]
	}
	return data
}
