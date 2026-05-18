//go:build ignore

package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/pubsub"
)

// Tune these two constants freely — safe at any scale.
const (
	messageCount   = 1_000_000 // Total messages to publish
	workerPoolSize = 200       // Max concurrent goroutines — safe ceiling
)

func main() {
	os.Setenv("PUBSUB_EMULATOR_HOST", "localhost:8085")

	ctx := context.Background()
	client, err := pubsub.NewClient(ctx, "local-test-project")
	if err != nil {
		panic(err)
	}
	defer client.Close()

	topic := client.Topic("payment-terminal-events")
	// Let the Pub/Sub client batch aggressively for max throughput
	topic.PublishSettings.CountThreshold = 1000
	topic.PublishSettings.DelayThreshold = 10 * time.Millisecond
	topic.PublishSettings.ByteThreshold = 10 * 1024 * 1024 // 10MB

	statuses := []string{"success", "failed"}
	connectors := []string{"NSDLMA", "EAZYPAY", "HDFC", "AXIS"}

	var (
		wg        sync.WaitGroup
		sem       = make(chan struct{}, workerPoolSize) // semaphore — caps goroutines
		published atomic.Int64
		failed    atomic.Int64
	)

	start := time.Now()

	// Progress ticker — prints stats every 2 seconds
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				p := published.Load()
				f := failed.Load()
				elapsed := time.Since(start).Seconds()
				fmt.Printf("⏳  published=%-8d  failed=%-6d  rate=%.0f msg/s\n",
					p, f, float64(p)/elapsed)
			case <-done:
				return
			}
		}
	}()

	for i := 0; i < messageCount; i++ {
		sem <- struct{}{} // acquire slot
		wg.Add(1)

		go func(n int) {
			defer func() {
				<-sem // release slot
				wg.Done()
			}()

			payload := fmt.Sprintf(`{"txn_id":"TXN%08d","merchant_id":"MERCHANT_%03d","ref_id":"ORDER_%08d","reference_no":"RRN%010d","connector_code":"%s","status":"%s","amount":"%.2f","currency":"INR","created_at":"%s"}`,
				rand.Intn(99_999_999),
				rand.Intn(100),
				rand.Intn(99_999_999),
				rand.Intn(999_999_999),
				connectors[rand.Intn(len(connectors))],
				statuses[rand.Intn(len(statuses))],
				float64(rand.Intn(10000))/100.0,
				time.Now().UTC().Format(time.RFC3339),
			)

			result := topic.Publish(ctx, &pubsub.Message{Data: []byte(payload)})
			if _, err := result.Get(ctx); err != nil {
				failed.Add(1)
			} else {
				published.Add(1)
			}
		}(i)
	}

	wg.Wait()
	close(done)

	elapsed := time.Since(start)
	p := published.Load()
	f := failed.Load()

	fmt.Printf("\n════════════════════════════════════════\n")
	fmt.Printf("✅ Published : %d\n", p)
	fmt.Printf("❌ Failed    : %d\n", f)
	fmt.Printf("⏱  Duration  : %s\n", elapsed.Round(time.Millisecond))
	fmt.Printf("🚀 Throughput: %.0f msg/s\n", float64(p)/elapsed.Seconds())
	fmt.Printf("════════════════════════════════════════\n")
}
