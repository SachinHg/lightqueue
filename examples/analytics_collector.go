package main

import (
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/aetinerio/lightqueue"
)

// AnalyticsEvent represents a user analytics event
type AnalyticsEvent struct {
	UserID     string                 `json:"user_id"`
	Event      string                 `json:"event"`
	Properties map[string]interface{} `json:"properties"`
	Timestamp  time.Time              `json:"timestamp"`
	SessionID  string                 `json:"session_id"`
}

// AnalyticsCollector demonstrates high-volume analytics event collection
func main() {
	fmt.Println("📊 LightQueue Analytics Collector Example")
	fmt.Println("==========================================")

	// Create analytics queue configuration for high volume
	config := &lightqueue.QueueConfig{
		Name:          "analytics",
		DataDir:       "./analytics_data",
		BufferSize:    1000, // Large buffer for high volume
		FlushInterval: 10 * time.Second,
		MaxRetries:    2,
		MessageTTL:    6 * time.Hour,
		EnableMetrics: true,
	}

	// Create and start queue
	queue, err := lightqueue.NewQueue(config)
	if err != nil {
		log.Fatal("Failed to create analytics queue:", err)
	}
	defer queue.Stop()

	fmt.Println("✅ Analytics queue created")

	// Simulate high-volume event generation
	fmt.Println("\n📤 Generating analytics events...")

	eventTypes := []string{
		"page_view", "button_click", "form_submit", "purchase",
		"signup", "login", "logout", "search", "product_view", "cart_add",
	}

	userIDs := []string{"user_001", "user_002", "user_003", "user_004", "user_005"}

	// Generate 100 events
	for i := 0; i < 100; i++ {
		event := generateRandomEvent(eventTypes, userIDs)
		priority := determineEventPriority(event.Event)

		err := queue.Publish("analytics", event, priority)
		if err != nil {
			log.Printf("Failed to queue event: %v", err)
		} else {
			fmt.Printf("  📈 Queued: [%s] %s from %s (priority: %d)\n",
				event.Event, event.Properties["page"], event.UserID, priority)
		}

		// Simulate high-frequency events
		time.Sleep(50 * time.Millisecond)
	}

	// Start analytics processors
	fmt.Println("\n👷 Starting analytics processors...")

	numProcessors := 2
	for i := 0; i < numProcessors; i++ {
		go analyticsProcessor(queue, fmt.Sprintf("processor-%d", i))
	}

	// Let processors work
	fmt.Println("⏳ Processing analytics events...")
	time.Sleep(15 * time.Second)

	// Show final statistics
	fmt.Println("\n📊 Analytics Collection Statistics:")
	stats := queue.GetStats()
	fmt.Printf("  📈 Total Events: %d\n", stats.TotalMessages)
	fmt.Printf("  ⏳ Pending: %d\n", stats.PendingCount)
	fmt.Printf("  🔄 Processing: %d\n", stats.ProcessingCount)
	fmt.Printf("  ✅ Processed: %d\n", stats.CompletedCount)
	fmt.Printf("  ❌ Failed: %d\n", stats.FailedCount)
	fmt.Printf("  🔁 Retries: %d\n", stats.RetryCount)

	// Show production stats for analytics insights
	fmt.Println("\n🔍 Production Statistics:")
	prodStats := queue.GetProductionStats()
	if queueStats, ok := prodStats["queue_stats"].(*lightqueue.QueueStats); ok {
		fmt.Printf("  📊 Buffer Size: %d\n", queueStats.BufferSize)
		fmt.Printf("  💾 Memory Usage: %d bytes\n", queueStats.MemoryUsage)
		fmt.Printf("  ⏱️  Last Flush: %v\n", queueStats.LastFlush)
		fmt.Printf("  🗄️  Database Size: %d bytes\n", queueStats.DatabaseSize)
	}

	fmt.Println("\n🎉 Analytics collector example completed!")
}

// analyticsProcessor processes analytics events in batches
func analyticsProcessor(queue *lightqueue.Queue, processorID string) {
	fmt.Printf("  🚀 Analytics processor %s started\n", processorID)

	batch := make([]AnalyticsEvent, 0, 20)
	ticker := time.NewTicker(5 * time.Second)

	for {
		select {
		case <-ticker.C:
			// Process batch when timer expires
			if len(batch) > 0 {
				processBatch(processorID, batch)
				batch = batch[:0] // Clear batch
			}

		default:
			// Try to consume events
			message, err := queue.Consume("analytics", processorID)
			if err != nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}

			// Parse event data
			eventData, ok := message.Data.(map[string]interface{})
			if !ok {
				log.Printf("Processor %s: Invalid event format", processorID)
				queue.Reject(message.ID, "invalid format")
				continue
			}

			// Convert to AnalyticsEvent
			event := AnalyticsEvent{
				UserID:    eventData["user_id"].(string),
				Event:     eventData["event"].(string),
				Timestamp: time.Now(),
			}

			// Add to batch
			batch = append(batch, event)
			queue.Acknowledge(message.ID)

			// Process batch when full
			if len(batch) >= 20 {
				processBatch(processorID, batch)
				batch = batch[:0]
			}
		}
	}
}

// processBatch simulates batch processing of analytics events
func processBatch(processorID string, events []AnalyticsEvent) {
	fmt.Printf("  📊 Processor %s processing batch of %d events\n", processorID, len(events))

	// Simulate batch processing (e.g., sending to analytics service)
	time.Sleep(time.Duration(len(events)*10) * time.Millisecond)

	// Simulate some processing failures
	if rand.Float32() < 0.05 { // 5% failure rate
		fmt.Printf("  ❌ Processor %s batch processing failed\n", processorID)
	} else {
		fmt.Printf("  ✅ Processor %s successfully processed batch\n", processorID)
	}
}

// generateRandomEvent creates a random analytics event
func generateRandomEvent(eventTypes, userIDs []string) AnalyticsEvent {
	eventType := eventTypes[rand.Intn(len(eventTypes))]
	userID := userIDs[rand.Intn(len(userIDs))]

	properties := map[string]interface{}{
		"page":     fmt.Sprintf("/page_%d", rand.Intn(10)),
		"referrer": fmt.Sprintf("https://example%d.com", rand.Intn(5)),
		"device":   []string{"desktop", "mobile", "tablet"}[rand.Intn(3)],
	}

	// Add event-specific properties
	switch eventType {
	case "purchase":
		properties["amount"] = rand.Float64() * 1000
		properties["currency"] = "USD"
	case "product_view":
		properties["product_id"] = fmt.Sprintf("prod_%d", rand.Intn(100))
	case "search":
		properties["query"] = fmt.Sprintf("search_term_%d", rand.Intn(20))
	}

	return AnalyticsEvent{
		UserID:     userID,
		Event:      eventType,
		Properties: properties,
		Timestamp:  time.Now(),
		SessionID:  fmt.Sprintf("session_%d", rand.Intn(1000)),
	}
}

// determineEventPriority assigns priority based on event importance
func determineEventPriority(eventType string) int {
	switch eventType {
	case "purchase", "signup":
		return 8 // High priority - business critical
	case "login", "logout":
		return 6 // Medium-high priority
	case "product_view", "cart_add":
		return 4 // Medium priority
	case "page_view", "button_click":
		return 2 // Low priority - high volume
	default:
		return 3 // Default medium-low priority
	}
}
