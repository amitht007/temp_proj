# ── Stage 1: Build ────────────────────────────────────────────────────
FROM golang:1.22-alpine AS builder

# Install git and ca-certificates
RUN apk add --no-cache git ca-certificates

WORKDIR /app

# Copy dependency manifests
COPY go.mod go.sum ./
RUN go mod download

# Copy the remaining source files
COPY . .

# Build a statically linked and optimized binary
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -ldflags="-s -w" \
    -o webhook-dispatcher .

# ── Stage 2: Run ─────────────────────────────────────────────────────
FROM alpine:3.19

# Install ca-certificates (critical for outbound SSL/TLS/HTTPS webhook calls)
# and tzdata for standardizing log and execution timezones
RUN apk add --no-cache ca-certificates tzdata

WORKDIR /app

# Create and run as a non-privileged system user for hardened container security
RUN adduser -D -g '' -u 10001 appuser
USER appuser

# Copy compiled executable from builder
COPY --from=builder /app/webhook-dispatcher .

# Expose default env placeholders (these will be supplied at runtime)
ENV GCP_PROJECT_ID="" \
    PUBSUB_SUBSCRIPTION_ID="" \
    DATABASE_URL="" \
    WEBHOOK_MAX_CONCURRENT="10" \
    LOG_LEVEL="info" \
    LOG_FORMAT="json"

# Execute the application
ENTRYPOINT ["./webhook-dispatcher"]
