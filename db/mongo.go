package db

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// BuildMongoClientFromSecret builds a MongoDB replica-set client with mTLS.
// Unlike the Rust equivalent (which must write cert files to disk because the
// Rust driver only accepts file paths), Go's MongoDB driver accepts a *tls.Config
// directly — so we build everything in-memory with zero filesystem access.
//
// Secret schema expected:
//
//	{
//	  "host1":   "node1.mongo.internal:27017",
//	  "host2":   "node2.mongo.internal:27017",
//	  "host3":   "node3.mongo.internal:27017",
//	  "replSet": "rs0",
//	  "pem":     "<PEM content of client cert + key>",
//	  "ca":      "<PEM content of CA cert>"
//	}
func BuildMongoClientFromSecret(ctx context.Context, secret MongoSecret, label string, certPrefix string) (*mongo.Client, error) {
	// ── 1. Validate required fields ───────────────────────────────────────
	if secret.Host1 == "" || secret.Host2 == "" || secret.Host3 == "" {
		return nil, fmt.Errorf("[%s] host1/host2/host3 are required in the secret", label)
	}
	if secret.ReplSet == "" {
		return nil, fmt.Errorf("[%s] replSet is required in the secret", label)
	}
	if secret.PEM == "" || secret.CA == "" {
		return nil, fmt.Errorf("[%s] pem and ca are required in the secret", label)
	}

	// ── 2. Build MongoDB replica-set URI ──────────────────────────────────
	uri := fmt.Sprintf(
		"mongodb://%s,%s,%s/?replicaSet=%s&tls=true&authMechanism=MONGODB-X509&authSource=%%24external",
		secret.Host1, secret.Host2, secret.Host3, secret.ReplSet,
	)

	// ── 3. Build mTLS config entirely in-memory ───────────────────────────
	// No file I/O needed — Go's driver takes *tls.Config directly.
	caCertPool := x509.NewCertPool()
	if !caCertPool.AppendCertsFromPEM([]byte(secret.CA)) {
		return nil, fmt.Errorf("[%s] failed to append CA cert to pool", label)
	}

	// PEM file contains both the client certificate and private key concatenated
	clientCert, err := tls.X509KeyPair([]byte(secret.PEM), []byte(secret.PEM))
	if err != nil {
		return nil, fmt.Errorf("[%s] failed to parse client X509 key pair: %w", label, err)
	}

	tlsCfg := &tls.Config{
		RootCAs:      caCertPool,
		Certificates: []tls.Certificate{clientCert},
	}

	clientOpts := options.Client().
		ApplyURI(uri).
		SetTLSConfig(tlsCfg)

	// ── 4. Connect ────────────────────────────────────────────────────────
	slog.Info(fmt.Sprintf("[%s] Connecting to MongoDB replica set", label), "repl_set", secret.ReplSet)

	client, err := mongo.Connect(ctx, clientOpts)
	if err != nil {
		return nil, fmt.Errorf("[%s] failed to create MongoDB client: %w", label, err)
	}

	// Ping to verify the connection is actually alive
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("[%s] MongoDB ping failed (replica set=%s): %w", label, secret.ReplSet, err)
	}

	slog.Info(fmt.Sprintf("[%s] MongoDB connection established", label), "repl_set", secret.ReplSet)
	return client, nil
}

