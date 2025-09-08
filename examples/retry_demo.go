package main

import (
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/aetinerio/lightqueue"
)

// RetryDemo demonstrates retry logic and exponential backoff
func main() {
	fmt.Println("🔄 LightQueue Retry Logic Demo")
	fmt.Println("===============================")

	// Create queue with retry configuration
	config := &lightqueue.QueueConfig{
		Name:          "retry_demo",
		DataDir:       "./retry_data",
		BufferSize:    10,
		FlushInterval: 2 * time.Second,
		MaxRetries:    5,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
		// Retry configuration
		RetryBaseDelay:  1 * time.Second,
		RetryMaxDelay:   30 * time.Second,
		RetryMultiplier: 2.0,
		RetryJitter:     true,
	}

	// Create and start queue
	queue, err := lightqueue.NewQueue(config)
	if err != nil {
		log.Fatal("Failed to create retry demo queue:", err)
	}
	defer queue.Stop()

	fmt.Println("✅ Retry demo queue created")
	fmt.Printf("   Max Retries: %d\n", config.MaxRetries)
	fmt.Printf("   Base Delay: %v\n", config.RetryBaseDelay)
	fmt.Printf("   Max Delay: %v\n", config.RetryMaxDelay)
	fmt.Printf("   Multiplier: %.1f\n", config.RetryMultiplier)
	fmt.Printf("   Jitter: %v\n", config.RetryJitter)

	// Create messages that will fail processing
	fmt.Println("\n📤 Publishing messages that will fail...")

	messages := []struct {
		id       string
		data     string
		priority int
		failRate float64 // Probability of failure (0.0 to 1.0)
	}{
		{"msg_1", "This message will fail 90% of the time", 5, 0.9},
		{"msg_2", "This message will fail 50% of the time", 3, 0.5},
		{"msg_3", "This message will fail 20% of the time", 7, 0.2},
		{"msg_4", "This message will always succeed", 1, 0.0},
		{"msg_5", "This message will always fail", 2, 1.0},
	}

	for _, msg := range messages {
		err := queue.Publish("retry_test", msg.data, msg.priority)
		if err != nil {
			log.Printf("Failed to publish message: %v", err)
		} else {
			fmt.Printf("  📨 Published: %s (fail rate: %.0f%%)\n", msg.data, msg.failRate*100)
		}
	}

	// Force flush
	err = queue.Flush()
	if err != nil {
		log.Printf("Failed to flush: %v", err)
	}

	// Start worker to process messages
	fmt.Println("\n👷 Starting retry worker...")
	go retryWorker(queue, "retry-worker")

	// Monitor retry behavior
	fmt.Println("⏳ Monitoring retry behavior...")

	start := time.Now()
	timeout := 60 * time.Second

	for time.Since(start) < timeout {
		stats := queue.GetStats()

		fmt.Printf("\r  📊 Stats: Pending=%d, Processing=%d, Completed=%d, Failed=%d, Retries=%d",
			stats.PendingCount, stats.ProcessingCount, stats.CompletedCount, stats.FailedCount, stats.RetryCount)

		// Check if all messages are processed
		if stats.PendingCount == 0 && stats.ProcessingCount == 0 {
			fmt.Println("\n  ✅ All messages processed!")
			break
		}

		time.Sleep(2 * time.Second)
	}

	// Show final statistics
	fmt.Println("\n\n📊 Final Retry Statistics:")
	stats := queue.GetStats()
	fmt.Printf("  📈 Total Messages: %d\n", stats.TotalMessages)
	fmt.Printf("  ⏳ Pending: %d\n", stats.PendingCount)
	fmt.Printf("  🔄 Processing: %d\n", stats.ProcessingCount)
	fmt.Printf("  ✅ Completed: %d\n", stats.CompletedCount)
	fmt.Printf("  ❌ Failed: %d\n", stats.FailedCount)
	fmt.Printf("  🔁 Total Retries: %d\n", stats.RetryCount)

	// Show retry patterns
	fmt.Println("\n🔄 Retry Pattern Analysis:")
	fmt.Println("   • Exponential backoff prevents overwhelming the system")
	fmt.Println("   • Jitter prevents thundering herd problems")
	fmt.Println("   • Failed messages go to Dead Letter Queue after max retries")
	fmt.Println("   • High priority messages are retried first")

	fmt.Println("\n🎉 Retry demo completed!")
}

// retryWorker processes messages with simulated failures
func retryWorker(queue *lightqueue.Queue, workerID string) {
	fmt.Printf("  🚀 Retry worker %s started\n", workerID)

	for {
		message, err := queue.Consume("retry_test", workerID)
		if err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}

		// Extract message data
		messageData, ok := message.Data.(string)
		if !ok {
			log.Printf("Worker %s: Invalid message format", workerID)
			queue.Reject(message.ID, "invalid format")
			continue
		}

		fmt.Printf("  🔄 Worker %s processing: %s (attempt %d/%d)\n",
			workerID, messageData, message.Attempts+1, message.MaxAttempts)

		// Simulate processing with failure based on message content
		success := simulateProcessing(messageData, message.Attempts)

		if success {
			fmt.Printf("  ✅ Worker %s succeeded: %s\n", workerID, messageData)
			queue.Acknowledge(message.ID)
		} else {
			fmt.Printf("  ❌ Worker %s failed: %s (will retry)\n", workerID, messageData)
			queue.Reject(message.ID, "processing failed")
		}

		// Simulate processing time
		time.Sleep(time.Duration(rand.Intn(500)+200) * time.Millisecond)
	}
}

// simulateProcessing simulates message processing with different failure rates
func simulateProcessing(messageData string, attempts int) bool {
	// Messages with higher attempt counts are more likely to succeed (eventual consistency)
	successBonus := float64(attempts) * 0.1

	// Determine failure rate based on message content
	var baseFailureRate float64
	switch {
	case contains(messageData, "90%"):
		baseFailureRate = 0.9
	case contains(messageData, "50%"):
		baseFailureRate = 0.5
	case contains(messageData, "20%"):
		baseFailureRate = 0.2
	case contains(messageData, "always succeed"):
		baseFailureRate = 0.0
	case contains(messageData, "always fail"):
		baseFailureRate = 1.0
	default:
		baseFailureRate = 0.3
	}

	// Adjust failure rate based on attempts
	adjustedFailureRate := baseFailureRate - successBonus
	if adjustedFailureRate < 0 {
		adjustedFailureRate = 0
	}

	// Simulate processing
	time.Sleep(time.Duration(rand.Intn(200)+100) * time.Millisecond)

	// Return success based on adjusted failure rate
	return rand.Float64() > adjustedFailureRate
}

// contains checks if a string contains a substring
func contains(s, substr string) bool {
	return len(s) >= len(substr) && s[:len(substr)] == substr ||
		len(s) > len(substr) && contains(s[1:], substr)
}
