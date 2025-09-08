package lightqueue

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// TestE2ECompleteWorkflow tests a complete workflow from publish to completion
func TestE2ECompleteWorkflow(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_e2e")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create queue
	config := &QueueConfig{
		Name:          "e2e_test_queue",
		DataDir:       tempDir,
		BufferSize:    10,
		FlushInterval: 100 * time.Millisecond, // Fast flush for testing
		MaxRetries:    2,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Test data
	testMessages := []struct {
		topic    string
		data     interface{}
		priority int
	}{
		{"user_feedback", map[string]interface{}{"user_id": 1, "rating": 5}, 1},
		{"system_alert", map[string]interface{}{"level": "high", "message": "CPU high"}, 3},
		{"data_sync", map[string]interface{}{"table": "users", "count": 1000}, 2},
		{"user_feedback", map[string]interface{}{"user_id": 2, "rating": 4}, 1},
		{"system_alert", map[string]interface{}{"level": "medium", "message": "Memory usage"}, 3},
	}

	// Publish all messages
	for _, msg := range testMessages {
		err := queue.Publish(msg.topic, msg.data, msg.priority)
		if err != nil {
			t.Fatalf("Failed to publish message: %v", err)
		}
	}

	// Wait for flush
	time.Sleep(200 * time.Millisecond)

	// Verify all messages were published
	stats := queue.GetStats()
	if stats.TotalMessages != 5 {
		t.Errorf("Expected 5 total messages, got %d", stats.TotalMessages)
	}

	if stats.PendingCount != 5 {
		t.Errorf("Expected 5 pending messages, got %d", stats.PendingCount)
	}

	// Consume messages by topic and verify priority order
	consumedMessages := make(map[string][]*Message)

	// Consume system alerts (highest priority)
	for i := 0; i < 2; i++ {
		msg, err := queue.Consume("system_alert", "alert_consumer")
		if err != nil {
			t.Fatalf("Failed to consume system alert: %v", err)
		}
		consumedMessages["system_alert"] = append(consumedMessages["system_alert"], msg)
	}

	// Consume data sync (medium priority)
	msg, err := queue.Consume("data_sync", "sync_consumer")
	if err != nil {
		t.Fatalf("Failed to consume data sync: %v", err)
	}
	consumedMessages["data_sync"] = append(consumedMessages["data_sync"], msg)

	// Consume user feedback (lowest priority)
	for i := 0; i < 2; i++ {
		msg, err := queue.Consume("user_feedback", "feedback_consumer")
		if err != nil {
			t.Fatalf("Failed to consume user feedback: %v", err)
		}
		consumedMessages["user_feedback"] = append(consumedMessages["user_feedback"], msg)
	}

	// Verify processing status
	stats = queue.GetStats()
	if stats.ProcessingCount != 5 {
		t.Errorf("Expected 5 processing messages, got %d", stats.ProcessingCount)
	}

	if stats.PendingCount != 0 {
		t.Errorf("Expected 0 pending messages, got %d", stats.PendingCount)
	}

	// Acknowledge all messages
	for _, messages := range consumedMessages {
		for _, msg := range messages {
			err := queue.Acknowledge(msg.ID)
			if err != nil {
				t.Fatalf("Failed to acknowledge message %s: %v", msg.ID, err)
			}
		}
	}

	// Verify completion
	stats = queue.GetStats()
	if stats.CompletedCount != 5 {
		t.Errorf("Expected 5 completed messages, got %d", stats.CompletedCount)
	}

	if stats.ProcessingCount != 0 {
		t.Errorf("Expected 0 processing messages, got %d", stats.ProcessingCount)
	}

	// Verify no more messages available
	_, err = queue.Consume("system_alert", "consumer")
	if err == nil {
		t.Error("Expected no more messages available")
	}
}

// TestE2ERetryAndDeadLetter tests retry logic and dead letter queue
func TestE2ERetryAndDeadLetter(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_e2e_retry")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create queue with low retry limit
	config := &QueueConfig{
		Name:          "e2e_retry_test",
		DataDir:       tempDir,
		BufferSize:    5,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    1, // Only 1 retry allowed
		MessageTTL:    1 * time.Hour,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Publish message
	err = queue.Publish("test", "retry_test_data", 1)
	if err != nil {
		t.Fatalf("Failed to publish message: %v", err)
	}

	// Consume and reject (first attempt)
	msg1, err := queue.Consume("test", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume message: %v", err)
	}

	err = queue.Reject(msg1.ID, "first failure")
	if err != nil {
		t.Fatalf("Failed to reject message: %v", err)
	}

	// Verify retry status
	stats := queue.GetStats()
	if stats.RetryCount != 1 {
		t.Errorf("Expected 1 retry, got %d", stats.RetryCount)
	}

	// Consume retried message
	msg2, err := queue.Consume("test", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume retried message: %v", err)
	}

	// Verify attempts count
	if msg2.Attempts != 1 {
		t.Errorf("Expected 1 attempt, got %d", msg2.Attempts)
	}

	// Reject again (exceeds max retries)
	err = queue.Reject(msg2.ID, "final failure")
	if err != nil {
		t.Fatalf("Failed to reject message again: %v", err)
	}

	// Verify message moved to dead letter
	stats = queue.GetStats()
	if stats.FailedCount != 1 {
		t.Errorf("Expected 1 failed message, got %d", stats.FailedCount)
	}

	// Wait a bit for dead letter operation to complete
	time.Sleep(100 * time.Millisecond)

	// Verify no more messages available
	_, err = queue.Consume("test", "consumer")
	if err == nil {
		t.Error("Expected no more messages available")
	}

	// Verify dead letter queue has the message
	deadLetterDir := filepath.Join(tempDir, "dead_letter")
	files, err := os.ReadDir(deadLetterDir)
	if err != nil {
		t.Fatalf("Failed to read dead letter directory: %v", err)
	}

	if len(files) != 1 {
		t.Errorf("Expected 1 dead letter file, got %d", len(files))
	}

	// Read and verify dead letter content
	deadLetterFile := filepath.Join(deadLetterDir, files[0].Name())
	data, err := os.ReadFile(deadLetterFile)
	if err != nil {
		t.Fatalf("Failed to read dead letter file: %v", err)
	}

	var deadLetterEntry struct {
		Message
		DeadLetterReason string    `json:"dead_letter_reason"`
		DeadLetterTime   time.Time `json:"dead_letter_time"`
	}

	err = json.Unmarshal(data, &deadLetterEntry)
	if err != nil {
		t.Fatalf("Failed to unmarshal dead letter entry: %v", err)
	}

	if deadLetterEntry.DeadLetterReason != "final failure" {
		t.Errorf("Expected dead letter reason 'final failure', got '%s'", deadLetterEntry.DeadLetterReason)
	}

	if deadLetterEntry.Message.Data != "retry_test_data" {
		t.Errorf("Expected dead letter data 'retry_test_data', got '%v'", deadLetterEntry.Message.Data)
	}
}

// TestE2EPersistenceAndRecovery tests queue persistence across restarts
func TestE2EPersistenceAndRecovery(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_e2e_persistence")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create first queue instance
	config1 := &QueueConfig{
		Name:          "e2e_persistence_test",
		DataDir:       tempDir,
		BufferSize:    5,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    2,
		MessageTTL:    1 * time.Hour,
	}

	queue1, err := NewQueue(config1)
	if err != nil {
		t.Fatalf("Failed to create first queue: %v", err)
	}

	// Publish messages with different priorities
	testData := []struct {
		topic    string
		data     string
		priority int
	}{
		{"high", "high_priority_data", 3},
		{"medium", "medium_priority_data", 2},
		{"low", "low_priority_data", 1},
	}

	for _, td := range testData {
		err := queue1.Publish(td.topic, td.data, td.priority)
		if err != nil {
			t.Fatalf("Failed to publish message: %v", err)
		}
	}

	// Wait for flush
	time.Sleep(200 * time.Millisecond)

	// Force flush to ensure all messages are persisted
	err = queue1.Flush()
	if err != nil {
		t.Fatalf("Failed to flush messages: %v", err)
	}

	// Consume one message to test partial processing
	_, err = queue1.Consume("high", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume message: %v", err)
	}

	// Wait a bit for the async database write to complete
	time.Sleep(50 * time.Millisecond)

	// Don't acknowledge - leave it in processing state

	// Stop first queue
	queue1.Stop()

	// Create second queue instance (should load existing messages)
	config2 := &QueueConfig{
		Name:          "e2e_persistence_test",
		DataDir:       tempDir,
		BufferSize:    5,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    2,
		MessageTTL:    1 * time.Hour,
	}

	queue2, err := NewQueue(config2)
	if err != nil {
		t.Fatalf("Failed to create second queue: %v", err)
	}
	defer queue2.Stop()

	// Verify messages were loaded correctly
	stats := queue2.GetStats()
	if stats.PendingCount != 2 { // 2 pending, 1 processing
		t.Errorf("Expected 2 pending messages after restart, got %d", stats.PendingCount)
	}

	if stats.TotalMessages != 3 {
		t.Errorf("Expected 3 total messages after restart, got %d", stats.TotalMessages)
	}

	// Also verify that the processing message is loaded
	if stats.ProcessingCount != 1 {
		t.Errorf("Expected 1 processing message after restart, got %d", stats.ProcessingCount)
	}

	// Consume remaining messages in priority order
	msg1, err := queue2.Consume("medium", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume medium priority message: %v", err)
	}

	if msg1.Data != "medium_priority_data" {
		t.Errorf("Expected medium priority data, got '%v'", msg1.Data)
	}

	msg2, err := queue2.Consume("low", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume low priority message: %v", err)
	}

	if msg2.Data != "low_priority_data" {
		t.Errorf("Expected low priority data, got '%v'", msg2.Data)
	}

	// Acknowledge all messages
	queue2.Acknowledge(msg1.ID)
	queue2.Acknowledge(msg2.ID)

	// Verify completion
	stats = queue2.GetStats()
	if stats.CompletedCount != 2 {
		t.Errorf("Expected 2 completed messages, got %d", stats.CompletedCount)
	}
}

// TestE2EConcurrentPublishersConsumers tests high-concurrency scenarios
func TestE2EConcurrentPublishersConsumers(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_e2e_concurrent")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create queue
	config := &QueueConfig{
		Name:          "e2e_concurrent_test",
		DataDir:       tempDir,
		BufferSize:    50,
		FlushInterval: 200 * time.Millisecond,
		MaxRetries:    2,
		MessageTTL:    1 * time.Hour,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Test parameters
	publisherCount := 20
	messagesPerPublisher := 10
	consumerCount := 10
	totalMessages := publisherCount * messagesPerPublisher

	// Start publishers
	var wg sync.WaitGroup
	publishErrors := make(chan error, totalMessages)

	for i := 0; i < publisherCount; i++ {
		wg.Add(1)
		go func(publisherID int) {
			defer wg.Done()

			for j := 0; j < messagesPerPublisher; j++ {
				messageData := map[string]interface{}{
					"publisher_id": publisherID,
					"message_id":   j,
					"timestamp":    time.Now().Unix(),
				}

				err := queue.Publish("concurrent_test", messageData, publisherID%3+1)
				if err != nil {
					publishErrors <- fmt.Errorf("publisher %d failed to publish message %d: %v", publisherID, j, err)
				}
			}
		}(i)
	}

	// Wait for all publishers to finish
	wg.Wait()
	close(publishErrors)

	// Check for publish errors
	for err := range publishErrors {
		t.Errorf("Publish error: %v", err)
	}

	// Wait for flush
	time.Sleep(300 * time.Millisecond)

	// Verify all messages were published
	stats := queue.GetStats()
	if stats.TotalMessages != totalMessages {
		t.Errorf("Expected %d total messages, got %d", totalMessages, stats.TotalMessages)
	}

	// Start consumers
	consumedMessages := make(chan *Message, totalMessages)
	consumeErrors := make(chan error, totalMessages)

	for i := 0; i < consumerCount; i++ {
		wg.Add(1)
		go func(consumerID int) {
			defer wg.Done()

			for {
				message, err := queue.Consume("concurrent_test", fmt.Sprintf("consumer_%d", consumerID))
				if err != nil {
					break // No more messages
				}

				// Simulate processing time
				time.Sleep(10 * time.Millisecond)

				// Acknowledge message
				err = queue.Acknowledge(message.ID)
				if err != nil {
					consumeErrors <- fmt.Errorf("consumer %d failed to acknowledge message %s: %v", consumerID, message.ID, err)
				}

				consumedMessages <- message
			}
		}(i)
	}

	// Wait for all consumers to finish
	wg.Wait()
	close(consumedMessages)
	close(consumeErrors)

	// Check for consume errors
	for err := range consumeErrors {
		t.Errorf("Consume error: %v", err)
	}

	// Verify all messages were consumed
	consumedCount := 0
	for range consumedMessages {
		consumedCount++
	}

	if consumedCount != totalMessages {
		t.Errorf("Expected %d consumed messages, got %d", totalMessages, consumedCount)
	}

	// Verify final stats
	stats = queue.GetStats()
	if stats.CompletedCount != totalMessages {
		t.Errorf("Expected %d completed messages, got %d", totalMessages, stats.CompletedCount)
	}

	if stats.PendingCount != 0 {
		t.Errorf("Expected 0 pending messages, got %d", stats.PendingCount)
	}

	if stats.ProcessingCount != 0 {
		t.Errorf("Expected 0 processing messages, got %d", stats.ProcessingCount)
	}
}

// TestE2EMessageExpiration tests message expiration and cleanup
func TestE2EMessageExpiration(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_e2e_expiration")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create queue with very short TTL
	config := &QueueConfig{
		Name:          "e2e_expiration_test",
		DataDir:       tempDir,
		BufferSize:    5,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    2,
		MessageTTL:    100 * time.Millisecond, // Very short TTL
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Publish messages
	for i := 0; i < 3; i++ {
		err := queue.Publish("expiration_test", fmt.Sprintf("message_%d", i), i+1)
		if err != nil {
			t.Fatalf("Failed to publish message %d: %v", i, err)
		}
	}

	// Wait for flush
	time.Sleep(150 * time.Millisecond)

	// Wait for messages to expire
	time.Sleep(150 * time.Millisecond)

	// Try to consume expired messages
	for i := 0; i < 3; i++ {
		_, err := queue.Consume("expiration_test", "consumer")
		if err == nil {
			t.Errorf("Expected error for expired message %d", i)
		}
	}

	// Wait a bit for dead letter operations to complete
	time.Sleep(100 * time.Millisecond)

	// Verify all messages moved to dead letter
	deadLetterDir := filepath.Join(tempDir, "dead_letter")
	files, err := os.ReadDir(deadLetterDir)
	if err != nil {
		t.Fatalf("Failed to read dead letter directory: %v", err)
	}

	if len(files) != 3 {
		t.Errorf("Expected 3 dead letter files, got %d", len(files))
	}

	// Verify final stats
	stats := queue.GetStats()
	if stats.PendingCount != 0 {
		t.Errorf("Expected 0 pending messages after expiration, got %d", stats.PendingCount)
	}

	if stats.TotalMessages != 3 {
		t.Errorf("Expected 3 total messages, got %d", stats.TotalMessages)
	}
}

// TestE2EQueueShutdown tests graceful shutdown behavior
func TestE2EQueueShutdown(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_e2e_shutdown")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create queue
	config := &QueueConfig{
		Name:          "e2e_shutdown_test",
		DataDir:       tempDir,
		BufferSize:    5,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    2,
		MessageTTL:    1 * time.Hour,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}

	// Publish messages
	for i := 0; i < 5; i++ {
		err := queue.Publish("shutdown_test", fmt.Sprintf("message_%d", i), i+1)
		if err != nil {
			t.Fatalf("Failed to publish message %d: %v", i, err)
		}
	}

	// Wait for flush
	time.Sleep(150 * time.Millisecond)

	// Shutdown queue
	queue.Stop()

	// Verify database files exist
	dbPath := filepath.Join(tempDir, "e2e_shutdown_test.db")
	if _, err := os.Stat(dbPath); os.IsNotExist(err) {
		t.Errorf("Expected database file to exist after shutdown")
	}

	// Verify dead letter directory exists
	deadLetterDir := filepath.Join(tempDir, "dead_letter")
	if _, err := os.Stat(deadLetterDir); os.IsNotExist(err) {
		t.Errorf("Expected dead letter directory to exist after shutdown")
	}
}
