package db

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// BuildMongoClientFromSecret is the Go equivalent of build_mongo_client_from_secret
// in the Rust om-client-secrets service. It takes a MongoSecret (fetched from GCP
// Secret Manager), writes the mTLS cert/CA to disk, builds the replica-set URI,
// and returns a connected *mongo.Client.
//
// Secret schema expected (matches Rust reference):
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
	// ── 1. Validate required fields ──────────────────────────────────────
	if secret.Host1 == "" || secret.Host2 == "" || secret.Host3 == "" {
		return nil, fmt.Errorf("[%s] host1/host2/host3 are required in the secret", label)
	}
	if secret.ReplSet == "" {
		return nil, fmt.Errorf("[%s] replSet is required in the secret", label)
	}
	if secret.PEM == "" || secret.CA == "" {
		return nil, fmt.Errorf("[%s] pem and ca are required in the secret", label)
	}

	// ── 2. Write TLS cert files to disk ──────────────────────────────────
	certDir := filepath.Join("/app/certs", certPrefix)
	pemPath := filepath.Join(certDir, "client.pem")
	caPath := filepath.Join(certDir, "ca.pem")

	if err := os.MkdirAll(certDir, 0700); err != nil {
		return nil, fmt.Errorf("[%s] failed to create cert directory %q: %w", label, certDir, err)
	}
	if err := os.WriteFile(pemPath, []byte(secret.PEM), 0600); err != nil {
		return nil, fmt.Errorf("[%s] failed to write client PEM to %q: %w", label, pemPath, err)
	}
	if err := os.WriteFile(caPath, []byte(secret.CA), 0600); err != nil {
		return nil, fmt.Errorf("[%s] failed to write CA PEM to %q: %w", label, caPath, err)
	}

	slog.Info(fmt.Sprintf("[%s] TLS certs written", label), "pem", pemPath, "ca", caPath)

	// ── 3. Build MongoDB replica-set URI ──────────────────────────────────
	// Matches the Rust URI format:
	//   mongodb://h1,h2,h3/?replicaSet=rs0&tls=true&authMechanism=MONGODB-X509&authSource=$external
	uri := fmt.Sprintf(
		"mongodb://%s,%s,%s/?replicaSet=%s&tls=true&authMechanism=MONGODB-X509&authSource=%%24external",
		secret.Host1, secret.Host2, secret.Host3, secret.ReplSet,
	)

	// ── 4. Configure mTLS client options ─────────────────────────────────
	caCert, err := os.ReadFile(caPath)
	if err != nil {
		return nil, fmt.Errorf("[%s] failed to read CA file: %w", label, err)
	}
	caCertPool := x509.NewCertPool()
	if !caCertPool.AppendCertsFromPEM(caCert) {
		return nil, fmt.Errorf("[%s] failed to append CA cert to pool", label)
	}

	// The PEM file contains both the certificate and the private key
	clientCert, err := tls.LoadX509KeyPair(pemPath, pemPath)
	if err != nil {
		return nil, fmt.Errorf("[%s] failed to load client X509 key pair: %w", label, err)
	}

	tlsCfg := &tls.Config{
		RootCAs:      caCertPool,
		Certificates: []tls.Certificate{clientCert},
	}

	clientOpts := options.Client().
		ApplyURI(uri).
		SetTLSConfig(tlsCfg)

	// ── 5. Connect ────────────────────────────────────────────────────────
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
