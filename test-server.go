//go:build ignore

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
)

func main() {
	port := ":9090" // Different port from your heartbeat server (8080)

	http.HandleFunc("/webhooks/payment", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Read headers
		fmt.Println("=====================================================")
		fmt.Println("✅ RECEIVED WEBHOOK POST REQUEST")
		fmt.Printf("Signature Header: %s\n", r.Header.Get("X-Webhook-Signature"))
		fmt.Printf("Timestamp Header: %s\n", r.Header.Get("X-Timestamp"))
		fmt.Printf("Txn ID Header:    %s\n", r.Header.Get("X-Txn-Id"))

		// Read and parse body
		bodyBytes, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "Error reading body", http.StatusInternalServerError)
			return
		}
		defer r.Body.Close()

		var payload map[string]interface{}
		if err := json.Unmarshal(bodyBytes, &payload); err != nil {
			fmt.Printf("❌ Failed to parse JSON: %v\n", err)
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}

		// Pretty print JSON
		prettyJSON, _ := json.MarshalIndent(payload, "", "  ")
		fmt.Printf("Payload:\n%s\n", string(prettyJSON))
		fmt.Println("=====================================================\n")

		// Return 200 OK so the dispatcher ACKs the message!
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status": "success"}`))
	})

	log.Printf("🚀 Local test receiver running on http://localhost%s/webhooks/payment", port)
	log.Fatal(http.ListenAndServe(port, nil))
}
