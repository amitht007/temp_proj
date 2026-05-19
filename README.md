# Webhook Dispatcher 🚀

A high-performance, event-driven Go microservice that consumes payment events from Google Cloud Pub/Sub and securely dispatches them to merchant webhook URLs. 

Designed for massive concurrency, high throughput, and robust network resilience.

## 🌟 Key Features

- **GCP Pub/Sub Integration:** Consumes events from a configured Pub/Sub subscription (`payment-terminal-events-sub`).
- **Cryptographic Security:** Every outgoing payload is signed using an `HMAC-SHA256` signature injected into the `X-Webhook-Signature` header.
- **High-Throughput Dispatcher:** Uses a heavily tuned HTTP client with aggressive connection pooling (`MaxIdleConnsPerHost=100`) to reuse TCP connections, achieving ultra-low latency dispatch times.
- **Resilient Exponential Backoff:** If the Pub/Sub connection drops, it automatically retries with jittered exponential backoff (2s → 60s) to prevent thundering herd problems.
- **Strict Delivery Guarantees:** 
  - `HTTP 2xx`: Acknowledges (ACKs) the message in GCP.
  - `Non-2xx / Network Timeout`: Negative Acknowledges (NACKs) the message so GCP can retry it later.
- **Multi-Environment Config:** Uses a hybrid configuration strategy (`.env` + `config.json`) supporting isolated variables for `dev`, `stage`, `uat`, `dc`, and `dr`.
- **Kubernetes Ready:** Includes a minimal HTTP heartbeat/liveness probe at `/oxymoney/webhook-dispatcher/api/HbtChk` and graceful shutdown hooks for safe rolling deployments.

---

## 🏗️ Architecture

1. **Subscriber (`subscriber.go`):** Pulls messages concurrently from GCP Pub/Sub based on `WEBHOOK_MAX_CONCURRENT`.
2. **Dispatcher (`dispatcher.go`):** Maps the incoming JSON event to the outgoing schema, hashes it, and makes a highly optimized POST request.
3. **Signer (`signer.go`):** Generates the `HMAC-SHA256` hex digest using the merchant's secret key.
4. **Heartbeat (`main.go`):** Exposes a lightweight `:8080` endpoint for Kubernetes liveness probes.

*(Note: The codebase currently operates in a globally-configured single-tenant mode, but contains preserved, commented-out logic in `config.go`, `subscriber.go`, and `main.go` to easily revert to multi-tenant database lookups via PostgreSQL).*

---

## 🚀 Getting Started

### Prerequisites
- Go 1.22+ or 1.25+
- Docker (for local emulator testing)
- Active GCP Project (or Pub/Sub Emulator)

### Configuration

Set your active environment in `.env`:
```env
APP_ENV=dev
```

Configure your infrastructure details in `config/config.json`:
```json
{
  "dev": {
    "gcp_project_id": "local-test-project",
    "pubsub_subscription_id": "flipkart-terminal-events-sub",
    "webhook_url": "http://localhost:9090/webhooks/payment",
    "webhook_secret": "dev-hmac-secret-change-me",
    "webhook_max_concurrent": 20,
    "log_level": "debug",
    "log_format": "text",
    "database_url": ""
  }
}
```

### Running Locally

1. Start the service:
```bash
go run main.go
```

2. (Optional) Run the dummy local receiver to watch webhooks land:
```bash
go run test-server.go
```

3. (Optional) Blast dummy events into the Pub/Sub emulator to stress-test throughput:
```bash
go run publish.go
```

---

## 🔒 Security & Logging

- **Payload Integrity:** Consumers must verify the `X-Webhook-Signature` header against the raw request body.
- **Log Safety:** Strict masking is enforced. The application only logs the destination domain (never the full URL) and completely redacts the webhook secret from memory and output. Uses Go's structured `log/slog` for JSON logging in production.

---

## 🐳 Docker & CI/CD

This repository includes a multi-stage `Dockerfile` optimized for Alpine Linux.
- **Stage 1:** Compiles a statically linked binary using `golang:1.25-alpine`.
- **Stage 2:** Packages it inside a lightweight `alpine:3.19` container running as a non-privileged user (`appuser`) for hardened security.

Deployment automation is managed via a Jenkins pipeline defined in `Jenkinsfile`.
