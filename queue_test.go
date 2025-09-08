package lightqueue

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// TestQueueCreation tests queue creation and configuration
func TestQueueCreation(t *testing.T) {
	// Create temporary directory
	tempDir, err := os.MkdirTemp("", "lightqueue_test")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Test with default config
	config := &QueueConfig{
		Name:          "test_queue",
		DataDir:       tempDir,
		BufferSize:    10,
		FlushInterval: 100 * time.Millisecond, // Fast flush for testing
		MaxRetries:    2,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    50 * time.Millisecond, // Short TTL for testing
		EnableMetrics: true,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Verify queue properties
	if queue.Name != "test_queue" {
		t.Errorf("Expected queue name 'test_queue', got '%s'", queue.Name)
	}

	if queue.bufferSize != 10 { // Default value
		t.Errorf("Expected buffer size 10, got %d", queue.bufferSize)
	}

	if queue.flushInterval != 100*time.Millisecond { // Default value
		t.Errorf("Expected flush interval 100ms, got %v", queue.flushInterval)
	}
}

// TestPublishAndConsume tests basic publish and consume operations
func TestPublishAndConsume(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_test")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	config := &QueueConfig{
		Name:          "test_queue",
		DataDir:       tempDir,
		BufferSize:    10,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    3,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Test data
	testData := map[string]interface{}{
		"user_id": 123,
		"rating":  5,
		"comment": "Great service!",
	}

	// Publish message
	err = queue.Publish("feedback", testData, 1)
	if err != nil {
		t.Fatalf("Failed to publish message: %v", err)
	}

	// Verify stats
	stats := queue.GetStats()
	if stats.PendingCount != 1 {
		t.Errorf("Expected 1 pending message, got %d", stats.PendingCount)
	}

	// Consume message
	message, err := queue.Consume("feedback", "test_consumer")
	if err != nil {
		t.Fatalf("Failed to consume message: %v", err)
	}

	// Verify message properties
	if message.Topic != "feedback" {
		t.Errorf("Expected topic 'feedback', got '%s'", message.Topic)
	}

	if message.Priority != 1 {
		t.Errorf("Expected priority 1, got %d", message.Priority)
	}

	if message.Status != StatusProcessing {
		t.Errorf("Expected status 'processing', got '%s'", message.Status)
	}

	if message.Consumer != "test_consumer" {
		t.Errorf("Expected consumer 'test_consumer', got '%s'", message.Consumer)
	}

	// Verify data
	consumedData, ok := message.Data.(map[string]interface{})
	if !ok {
		t.Fatalf("Failed to type assert message data")
	}

	if consumedData["user_id"] != 123 { // Direct type preservation
		t.Errorf("Expected user_id 123, got %v", consumedData["user_id"])
	}

	if consumedData["rating"] != 5 {
		t.Errorf("Expected rating 5, got %v", consumedData["rating"])
	}
}

// TestPriorityOrdering tests that messages are consumed in priority order
func TestPriorityOrdering(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_test")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	config := &QueueConfig{
		Name:          "test_queue",
		DataDir:       tempDir,
		BufferSize:    10,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    3,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Publish messages with different priorities
	queue.Publish("test", "low_priority", 1)
	queue.Publish("test", "high_priority", 3)
	queue.Publish("test", "medium_priority", 2)

	// Consume messages and verify priority order
	message1, err := queue.Consume("test", "consumer1")
	if err != nil {
		t.Fatalf("Failed to consume first message: %v", err)
	}

	if message1.Data != "high_priority" {
		t.Errorf("Expected first message to be 'high_priority', got '%v'", message1.Data)
	}

	message2, err := queue.Consume("test", "consumer2")
	if err != nil {
		t.Fatalf("Failed to consume second message: %v", err)
	}

	if message2.Data != "medium_priority" {
		t.Errorf("Expected second message to be 'medium_priority', got '%v'", message2.Data)
	}

	message3, err := queue.Consume("test", "consumer3")
	if err != nil {
		t.Fatalf("Failed to consume third message: %v", err)
	}

	if message3.Data != "low_priority" {
		t.Errorf("Expected third message to be 'low_priority', got '%v'", message3.Data)
	}
}

// TestAcknowledgeAndReject tests message acknowledgment and rejection
func TestAcknowledgeAndReject(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_test")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	config := &QueueConfig{
		Name:          "test_queue",
		DataDir:       tempDir,
		BufferSize:    10,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    3,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Publish message
	queue.Publish("test", "test_data", 1)

	// Consume message
	message, err := queue.Consume("test", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume message: %v", err)
	}

	// Verify processing status
	stats := queue.GetStats()
	if stats.ProcessingCount != 1 {
		t.Errorf("Expected 1 processing message, got %d", stats.ProcessingCount)
	}

	// Acknowledge message
	err = queue.Acknowledge(message.ID)
	if err != nil {
		t.Fatalf("Failed to acknowledge message: %v", err)
	}

	// Verify completed status
	stats = queue.GetStats()
	if stats.CompletedCount != 1 {
		t.Errorf("Expected 1 completed message, got %d", stats.CompletedCount)
	}

	if stats.ProcessingCount != 0 {
		t.Errorf("Expected 0 processing messages, got %d", stats.ProcessingCount)
	}
}

// TestRejectAndRetry tests message rejection and retry logic
func TestRejectAndRetry(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_test")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	config := &QueueConfig{
		Name:          "test_queue",
		DataDir:       tempDir,
		BufferSize:    10,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    2,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Publish message
	queue.Publish("test", "test_data", 1)

	// Consume message
	message, err := queue.Consume("test", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume message: %v", err)
	}

	// Reject message (first attempt)
	err = queue.Reject(message.ID, "processing failed")
	if err != nil {
		t.Fatalf("Failed to reject message: %v", err)
	}

	// Verify retry status
	stats := queue.GetStats()
	if stats.RetryCount != 1 {
		t.Errorf("Expected 1 retry, got %d", stats.RetryCount)
	}

	// Consume retried message
	message2, err := queue.Consume("test", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume retried message: %v", err)
	}

	// Verify attempts count
	if message2.Attempts != 1 {
		t.Errorf("Expected 1 attempt, got %d", message2.Attempts)
	}

	// Reject again (second attempt)
	err = queue.Reject(message2.ID, "processing failed again")
	if err != nil {
		t.Fatalf("Failed to reject message again: %v", err)
	}

	// Verify retry count
	stats = queue.GetStats()
	if stats.RetryCount != 2 {
		t.Errorf("Expected 2 retries, got %d", stats.RetryCount)
	}

	// Consume second retry
	message3, err := queue.Consume("test", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume second retry: %v", err)
	}

	// Reject final time (exceeds max retries)
	err = queue.Reject(message3.ID, "final failure")
	if err != nil {
		t.Fatalf("Failed to reject message final time: %v", err)
	}

	// Wait a bit for dead letter operation to complete
	time.Sleep(100 * time.Millisecond)

	// Verify message moved to dead letter
	stats = queue.GetStats()
	if stats.FailedCount != 1 {
		t.Errorf("Expected 1 failed message, got %d", stats.FailedCount)
	}

	// Verify no more messages available
	_, err = queue.Consume("test", "consumer")
	if err == nil {
		t.Error("Expected no more messages available")
	}
}

// TestMessageExpiration tests message expiration functionality
func TestMessageExpiration(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_test")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	config := &QueueConfig{
		Name:          "test_queue",
		DataDir:       tempDir,
		BufferSize:    10,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    3,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    100 * time.Millisecond, // Very short TTL for testing
		EnableMetrics: true,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Publish message
	queue.Publish("test", "test_data", 1)

	// Force flush to ensure message is in database
	err = queue.Flush()
	if err != nil {
		t.Fatalf("Failed to flush message: %v", err)
	}

	// Wait for message to expire
	time.Sleep(150 * time.Millisecond)

	// Try to consume expired message
	_, err = queue.Consume("test", "consumer")
	if err == nil {
		t.Error("Expected error for expired message")
	}

	// Wait a bit for dead letter operation to complete
	time.Sleep(100 * time.Millisecond)

	// Verify message moved to dead letter
	deadLetterDir := filepath.Join(tempDir, "dead_letter")
	files, err := os.ReadDir(deadLetterDir)
	if err != nil {
		t.Fatalf("Failed to read dead letter directory: %v", err)
	}

	if len(files) != 1 {
		t.Errorf("Expected 1 dead letter file, got %d", len(files))
	}
}

// TestBatchWriting tests the batch write functionality
func TestBatchWriting(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_test")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	config := &QueueConfig{
		Name:          "test_queue",
		DataDir:       tempDir,
		BufferSize:    5, // Small buffer for testing
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    3,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Fill buffer to trigger flush
	for i := 0; i < 6; i++ {
		err := queue.Publish("test", fmt.Sprintf("message_%d", i), i)
		if err != nil {
			t.Fatalf("Failed to publish message %d: %v", i, err)
		}
	}

	// Wait a bit for async flush
	time.Sleep(100 * time.Millisecond)

	// Verify buffer was flushed
	stats := queue.GetStats()
	if stats.BufferSize != 0 {
		t.Errorf("Expected buffer size 0 after flush, got %d", stats.BufferSize)
	}
}

// TestConcurrentAccess tests concurrent access to the queue
func TestConcurrentAccess(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_test")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	config := &QueueConfig{
		Name:          "test_queue",
		DataDir:       tempDir,
		BufferSize:    10,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    3,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Start multiple goroutines publishing messages
	publishDone := make(chan bool, 10)
	for i := 0; i < 10; i++ {
		go func(id int) {
			for j := 0; j < 10; j++ {
				queue.Publish("test", fmt.Sprintf("message_%d_%d", id, j), id%3)
			}
			publishDone <- true
		}(i)
	}

	// Wait for all publishers to finish
	for i := 0; i < 10; i++ {
		<-publishDone
	}

	// Verify all messages were published
	stats := queue.GetStats()
	expectedTotal := 100 // 10 goroutines * 10 messages each
	if stats.TotalMessages != expectedTotal {
		t.Errorf("Expected %d total messages, got %d", expectedTotal, stats.TotalMessages)
	}

	// Start multiple goroutines consuming messages
	consumeDone := make(chan bool, 5)
	consumedCount := 0
	var consumedMutex sync.Mutex

	for i := 0; i < 5; i++ {
		go func(id int) {
			for {
				message, err := queue.Consume("test", fmt.Sprintf("consumer_%d", id))
				if err != nil {
					break // No more messages
				}

				// Acknowledge message
				queue.Acknowledge(message.ID)

				consumedMutex.Lock()
				consumedCount++
				consumedMutex.Unlock()
			}
			consumeDone <- true
		}(i)
	}

	// Wait for all consumers to finish
	for i := 0; i < 5; i++ {
		<-consumeDone
	}

	// Verify all messages were consumed
	if consumedCount != expectedTotal {
		t.Errorf("Expected %d consumed messages, got %d", expectedTotal, consumedCount)
	}
}

// TestQueuePersistence tests that messages persist across queue restarts
func TestQueuePersistence(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_test")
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
		RetryDelay:    1 * time.Minute,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
	}

	queue1, err := NewQueue(config1)
	if err != nil {
		t.Fatalf("Failed to create first queue: %v", err)
	}

	// Publish messages
	queue1.Publish("test", "message1", 1)
	queue1.Publish("test", "message2", 2)
	queue1.Publish("test", "message3", 3)

	// Stop first queue
	queue1.Stop()

	// Create second queue instance (should load existing messages)
	config2 := &QueueConfig{
		Name:          "e2e_persistence_test",
		DataDir:       tempDir,
		BufferSize:    5,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    2,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
	}

	queue2, err := NewQueue(config2)
	if err != nil {
		t.Fatalf("Failed to create second queue: %v", err)
	}
	defer queue2.Stop()

	// Verify messages were loaded
	stats := queue2.GetStats()
	if stats.PendingCount != 3 {
		t.Errorf("Expected 3 pending messages after restart, got %d", stats.PendingCount)
	}

	// Consume messages and verify they're in correct order
	message1, err := queue2.Consume("test", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume first message: %v", err)
	}

	if message1.Data != "message3" { // Highest priority first
		t.Errorf("Expected first message to be 'message3', got '%v'", message1.Data)
	}

	message2, err := queue2.Consume("test", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume second message: %v", err)
	}

	if message2.Data != "message2" {
		t.Errorf("Expected second message to be 'message2', got '%v'", message2.Data)
	}

	message3, err := queue2.Consume("test", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume third message: %v", err)
	}

	if message3.Data != "message1" {
		t.Errorf("Expected third message to be 'message1', got '%v'", message3.Data)
	}
}

// TestQueueStats tests statistics collection
func TestQueueStats(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_test")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	config := &QueueConfig{
		Name:          "test_queue",
		DataDir:       tempDir,
		BufferSize:    10,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    3,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    1 * time.Hour,
		EnableMetrics: true,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Initial stats
	stats := queue.GetStats()
	if stats.PendingCount != 0 {
		t.Errorf("Expected 0 pending messages initially, got %d", stats.PendingCount)
	}

	// Publish messages
	queue.Publish("test", "message1", 1)
	queue.Publish("test", "message2", 2)

	// Check stats after publishing
	stats = queue.GetStats()
	if stats.PendingCount != 2 {
		t.Errorf("Expected 2 pending messages, got %d", stats.PendingCount)
	}

	if stats.TotalMessages != 2 {
		t.Errorf("Expected 2 total messages, got %d", stats.TotalMessages)
	}

	// Consume and acknowledge one message
	message, err := queue.Consume("test", "consumer")
	if err != nil {
		t.Fatalf("Failed to consume message: %v", err)
	}

	queue.Acknowledge(message.ID)

	// Check stats after acknowledgment
	stats = queue.GetStats()
	if stats.PendingCount != 1 {
		t.Errorf("Expected 1 pending message, got %d", stats.PendingCount)
	}

	if stats.CompletedCount != 1 {
		t.Errorf("Expected 1 completed message, got %d", stats.CompletedCount)
	}

	if stats.ProcessingCount != 0 {
		t.Errorf("Expected 0 processing messages, got %d", stats.ProcessingCount)
	}
}

// TestQueueCleanup tests cleanup of expired messages
func TestQueueCleanup(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "lightqueue_test")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	config := &QueueConfig{
		Name:          "test_queue",
		DataDir:       tempDir,
		BufferSize:    10,
		FlushInterval: 100 * time.Millisecond,
		MaxRetries:    3,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    50 * time.Millisecond, // Very short TTL for testing
		EnableMetrics: true,
	}

	queue, err := NewQueue(config)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	// Publish messages
	queue.Publish("test", "message1", 1)
	queue.Publish("test", "message2", 2)

	// Wait for messages to expire
	time.Sleep(100 * time.Millisecond)

	// Force flush to ensure messages are in database
	err = queue.Flush()
	if err != nil {
		t.Fatalf("Failed to flush messages: %v", err)
	}

	// Trigger cleanup
	err = queue.CleanupExpiredMessages()
	if err != nil {
		t.Fatalf("Failed to cleanup expired messages: %v", err)
	}

	// Wait a bit for dead letter operations to complete
	time.Sleep(200 * time.Millisecond)

	// Verify no messages available
	_, err = queue.Consume("test", "consumer")
	if err == nil {
		t.Error("Expected no messages available after cleanup")
	}

	// Verify dead letter queue has expired messages
	deadLetterDir := filepath.Join(tempDir, "dead_letter")
	files, err := os.ReadDir(deadLetterDir)
	if err != nil {
		t.Fatalf("Failed to read dead letter directory: %v", err)
	}

	if len(files) != 2 {
		t.Errorf("Expected 2 dead letter files, got %d", len(files))
	}
}
