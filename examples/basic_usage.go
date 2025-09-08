package main

import (
	"fmt"
	"log"
	"time"

	"github.com/aetinerio/lightqueue"
)

// BasicUsage demonstrates the fundamental LightQueue operations
func main() {
	fmt.Println("🚀 LightQueue Basic Usage Example")
	fmt.Println("==================================")

	// Create queue configuration
	config := &lightqueue.QueueConfig{
		Name:          "basic_example",
		DataDir:       "./example_data",
		BufferSize:    10,
		FlushInterval: 2 * time.Second,
		MaxRetries:    3,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
	}

	// Create and start queue
	queue, err := lightqueue.NewQueue(config)
	if err != nil {
		log.Fatal("Failed to create queue:", err)
	}
	defer queue.Stop()

	fmt.Println("✅ Queue created successfully")

	// Publish some messages with different priorities
	fmt.Println("\n📤 Publishing messages...")

	messages := []struct {
		topic    string
		data     string
		priority int
	}{
		{"notifications", "Welcome to LightQueue!", 1},
		{"alerts", "System maintenance in 1 hour", 8},
		{"notifications", "Your order has been shipped", 3},
		{"alerts", "Critical system error detected", 10},
		{"notifications", "Weekly newsletter available", 1},
	}

	for _, msg := range messages {
		err := queue.Publish(msg.topic, msg.data, msg.priority)
		if err != nil {
			log.Printf("Failed to publish message: %v", err)
		} else {
			fmt.Printf("  📨 Published: [%s] %s (priority: %d)\n", msg.topic, msg.data, msg.priority)
		}
	}

	// Force flush to ensure messages are persisted
	err = queue.Flush()
	if err != nil {
		log.Printf("Failed to flush: %v", err)
	}

	fmt.Println("\n📥 Consuming messages (highest priority first)...")

	// Consume messages
	consumedCount := 0
	for consumedCount < len(messages) {
		message, err := queue.Consume("notifications", "basic-consumer")
		if err != nil {
			// Try consuming from alerts topic
			message, err = queue.Consume("alerts", "basic-consumer")
			if err != nil {
				fmt.Println("  ⏳ No more messages available")
				break
			}
		}

		if message != nil {
			consumedCount++
			fmt.Printf("  📬 Consumed: [%s] %s (priority: %d, attempts: %d)\n",
				message.Topic, message.Data, message.Priority, message.Attempts)

			// Acknowledge successful processing
			err = queue.Acknowledge(message.ID)
			if err != nil {
				log.Printf("Failed to acknowledge message: %v", err)
			} else {
				fmt.Printf("  ✅ Acknowledged message: %s\n", message.ID)
			}
		}
	}

	// Show final statistics
	fmt.Println("\n📊 Final Statistics:")
	stats := queue.GetStats()
	fmt.Printf("  📈 Total Messages: %d\n", stats.TotalMessages)
	fmt.Printf("  ⏳ Pending: %d\n", stats.PendingCount)
	fmt.Printf("  🔄 Processing: %d\n", stats.ProcessingCount)
	fmt.Printf("  ✅ Completed: %d\n", stats.CompletedCount)
	fmt.Printf("  ❌ Failed: %d\n", stats.FailedCount)
	fmt.Printf("  🔁 Retry Count: %d\n", stats.RetryCount)

	fmt.Println("\n🎉 Basic usage example completed!")
}
