//go:build ignore

// publish.go
package main

import (
	"context"
	"fmt"
	"os"

	"cloud.google.com/go/pubsub"
)

func main() {
	// Tell this script to also use the local Docker emulator
	os.Setenv("PUBSUB_EMULATOR_HOST", "localhost:8085")

	ctx := context.Background()
	client, err := pubsub.NewClient(ctx, "local-test-project")
	if err != nil {
		panic(err)
	}

	topic := client.Topic("payment-terminal-events")

	// The raw JSON string from your Jira ticket
	mockPayload := `{
		"txn_id": "TXN0001ab2f1c3",
		"merchant_id": "ZPURSEM001",
		"ref_id": "ORDER_02345",
		"reference_no": "RRN1234567890",
		"connector_code": "NSDLMA",
		"status": "success",
		"amount": "100.00",
		"currency": "INR",
		"created_at": "2026-05-15T10:00:00Z"
	}`

	// Publish it
	result := topic.Publish(ctx, &pubsub.Message{
		Data: []byte(mockPayload),
	})

	id, err := result.Get(ctx)
	if err != nil {
		panic(err)
	}

	fmt.Printf("Published message ID: %s to local emulator\n", id)
}
