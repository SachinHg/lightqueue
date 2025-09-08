package lightqueue

import (
	"container/heap"
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestMessageHeapBasic tests basic heap operations
func TestMessageHeapBasic(t *testing.T) {
	h := &MessageHeap{}
	heap.Init(h)

	// Test empty heap
	if h.Len() != 0 {
		t.Errorf("Expected empty heap length 0, got %d", h.Len())
	}

	// Test Peek on empty heap
	if h.Peek() != nil {
		t.Errorf("Expected Peek on empty heap to return nil")
	}
}

// TestMessageHeapPushPop tests push and pop operations
func TestMessageHeapPushPop(t *testing.T) {
	h := &MessageHeap{}
	heap.Init(h)

	// Create test messages
	msg1 := &Message{
		ID:        "1",
		Priority:  1,
		Timestamp: time.Now(),
	}

	msg2 := &Message{
		ID:        "2",
		Priority:  3,
		Timestamp: time.Now().Add(-time.Hour), // Older timestamp
	}

	msg3 := &Message{
		ID:        "3",
		Priority:  2,
		Timestamp: time.Now(),
	}

	// Push messages
	heap.Push(h, msg1)
	heap.Push(h, msg2)
	heap.Push(h, msg3)

	// Verify length
	if h.Len() != 3 {
		t.Errorf("Expected heap length 3, got %d", h.Len())
	}

	// Pop messages and verify priority order
	popped1 := heap.Pop(h).(*Message)
	if popped1.Priority != 3 {
		t.Errorf("Expected first popped message priority 3, got %d", popped1.Priority)
	}

	popped2 := heap.Pop(h).(*Message)
	if popped2.Priority != 2 {
		t.Errorf("Expected second popped message priority 2, got %d", popped2.Priority)
	}

	popped3 := heap.Pop(h).(*Message)
	if popped3.Priority != 1 {
		t.Errorf("Expected third popped message priority 1, got %d", popped3.Priority)
	}

	// Verify heap is empty
	if h.Len() != 0 {
		t.Errorf("Expected empty heap after popping all messages, got length %d", h.Len())
	}
}

// TestMessageHeapPriorityOrdering tests priority-based ordering
func TestMessageHeapPriorityOrdering(t *testing.T) {
	h := &MessageHeap{}
	heap.Init(h)

	// Create messages with same priority but different timestamps
	msg1 := &Message{
		ID:        "1",
		Priority:  1,
		Timestamp: time.Now().Add(-2 * time.Hour), // Oldest
	}

	msg2 := &Message{
		ID:        "2",
		Priority:  1,
		Timestamp: time.Now().Add(-1 * time.Hour), // Middle
	}

	msg3 := &Message{
		ID:        "3",
		Priority:  1,
		Timestamp: time.Now(), // Newest
	}

	// Push messages
	heap.Push(h, msg3) // Newest first
	heap.Push(h, msg1) // Oldest second
	heap.Push(h, msg2) // Middle third

	// Pop messages and verify timestamp order (oldest first for same priority)
	popped1 := heap.Pop(h).(*Message)
	if popped1.ID != "1" {
		t.Errorf("Expected first popped message ID '1' (oldest), got '%s'", popped1.ID)
	}

	popped2 := heap.Pop(h).(*Message)
	if popped2.ID != "2" {
		t.Errorf("Expected second popped message ID '2' (middle), got '%s'", popped2.ID)
	}

	popped3 := heap.Pop(h).(*Message)
	if popped3.ID != "3" {
		t.Errorf("Expected third popped message ID '3' (newest), got '%s'", popped3.ID)
	}
}

// TestMessageHeapMixedPriorities tests mixed priority scenarios
func TestMessageHeapMixedPriorities(t *testing.T) {
	h := &MessageHeap{}
	heap.Init(h)

	// Create messages with mixed priorities and timestamps
	msg1 := &Message{
		ID:        "1",
		Priority:  1,
		Timestamp: time.Now().Add(-1 * time.Hour), // Low priority, older
	}

	msg2 := &Message{
		ID:        "2",
		Priority:  3,
		Timestamp: time.Now(), // High priority, newer
	}

	msg3 := &Message{
		ID:        "3",
		Priority:  2,
		Timestamp: time.Now().Add(-2 * time.Hour), // Medium priority, oldest
	}

	// Push messages
	heap.Push(h, msg1)
	heap.Push(h, msg2)
	heap.Push(h, msg3)

	// Pop messages and verify priority order (highest first)
	popped1 := heap.Pop(h).(*Message)
	if popped1.Priority != 3 {
		t.Errorf("Expected first popped message priority 3, got %d", popped1.Priority)
	}

	popped2 := heap.Pop(h).(*Message)
	if popped2.Priority != 2 {
		t.Errorf("Expected second popped message priority 2, got %d", popped2.Priority)
	}

	popped3 := heap.Pop(h).(*Message)
	if popped3.Priority != 1 {
		t.Errorf("Expected third popped message priority 1, got %d", popped3.Priority)
	}
}

// TestMessageHeapPeek tests Peek functionality
func TestMessageHeapPeek(t *testing.T) {
	h := &MessageHeap{}
	heap.Init(h)

	// Test Peek on empty heap
	if h.Peek() != nil {
		t.Errorf("Expected Peek on empty heap to return nil")
	}

	// Add message
	msg := &Message{
		ID:        "1",
		Priority:  1,
		Timestamp: time.Now(),
	}
	heap.Push(h, msg)

	// Test Peek
	peeked := h.Peek()
	if peeked == nil {
		t.Errorf("Expected Peek to return message, got nil")
	}

	if peeked.ID != "1" {
		t.Errorf("Expected Peek to return message with ID '1', got '%s'", peeked.ID)
	}

	// Verify heap length unchanged
	if h.Len() != 1 {
		t.Errorf("Expected heap length 1 after Peek, got %d", h.Len())
	}
}

// TestMessageHeapRemoveByID tests RemoveByID functionality
func TestMessageHeapRemoveByID(t *testing.T) {
	h := &MessageHeap{}
	heap.Init(h)

	// Add messages
	msg1 := &Message{
		ID:        "1",
		Priority:  1,
		Timestamp: time.Now(),
	}

	msg2 := &Message{
		ID:        "2",
		Priority:  2,
		Timestamp: time.Now(),
	}

	heap.Push(h, msg1)
	heap.Push(h, msg2)

	// Test RemoveByID with existing message
	if !h.RemoveByID("1") {
		t.Error("Expected RemoveByID to return true for existing message")
	}

	if h.Len() != 1 {
		t.Errorf("Expected heap length 1 after removal, got %d", h.Len())
	}

	// Test RemoveByID with non-existing message
	if h.RemoveByID("999") {
		t.Error("Expected RemoveByID to return false for non-existing message")
	}

	if h.Len() != 1 {
		t.Errorf("Expected heap length unchanged after failed removal, got %d", h.Len())
	}

	// Verify remaining message
	remaining := heap.Pop(h).(*Message)
	if remaining.ID != "2" {
		t.Errorf("Expected remaining message ID '2', got '%s'", remaining.ID)
	}
}

// TestMessageHeapFindByID tests FindByID functionality
func TestMessageHeapFindByID(t *testing.T) {
	h := &MessageHeap{}
	heap.Init(h)

	// Test FindByID on empty heap
	if h.FindByID("1") != nil {
		t.Errorf("Expected FindByID on empty heap to return nil")
	}

	// Add message
	msg := &Message{
		ID:        "1",
		Priority:  1,
		Timestamp: time.Now(),
	}
	heap.Push(h, msg)

	// Test FindByID with existing message
	found := h.FindByID("1")
	if found == nil {
		t.Errorf("Expected FindByID to return message, got nil")
	}

	if found.ID != "1" {
		t.Errorf("Expected FindByID to return message with ID '1', got '%s'", found.ID)
	}

	// Test FindByID with non-existing message
	if h.FindByID("999") != nil {
		t.Errorf("Expected FindByID to return nil for non-existing message")
	}

	// Verify heap length unchanged
	if h.Len() != 1 {
		t.Errorf("Expected heap length 1 after FindByID, got %d", h.Len())
	}
}

// TestMessageHeapUpdatePriority tests UpdatePriority functionality
func TestMessageHeapUpdatePriority(t *testing.T) {
	h := &MessageHeap{}
	heap.Init(h)

	// Add message
	msg := &Message{
		ID:        "1",
		Priority:  1,
		Timestamp: time.Now(),
	}
	heap.Push(h, msg)

	// Test UpdatePriority with existing message
	if !h.UpdatePriority("1", 5) {
		t.Error("Expected UpdatePriority to return true for existing message")
	}

	// Verify priority updated
	found := h.FindByID("1")
	if found.Priority != 5 {
		t.Errorf("Expected updated priority 5, got %d", found.Priority)
	}

	// Test UpdatePriority with non-existing message
	if h.UpdatePriority("999", 10) {
		t.Error("Expected UpdatePriority to return false for non-existing message")
	}

	// Verify heap length unchanged
	if h.Len() != 1 {
		t.Errorf("Expected heap length unchanged after failed update, got %d", h.Len())
	}
}

// TestMessageHeapConcurrentAccess tests concurrent access to heap
func TestMessageHeapConcurrentAccess(t *testing.T) {
	h := &MessageHeap{}
	heap.Init(h)

	var mu sync.Mutex

	// Start multiple goroutines pushing messages
	pushDone := make(chan bool, 10)
	for i := 0; i < 10; i++ {
		go func(id int) {
			msg := &Message{
				ID:        fmt.Sprintf("%d", id),
				Priority:  id % 3,
				Timestamp: time.Now(),
			}

			mu.Lock()
			heap.Push(h, msg)
			mu.Unlock()

			pushDone <- true
		}(i)
	}

	// Wait for all pushers to finish
	for i := 0; i < 10; i++ {
		<-pushDone
	}

	// Verify all messages were added
	mu.Lock()
	length := h.Len()
	mu.Unlock()

	if length != 10 {
		t.Errorf("Expected heap length 10, got %d", length)
	}

	// Pop all messages and verify they're in priority order
	mu.Lock()
	lastPriority := 999
	for h.Len() > 0 {
		msg := heap.Pop(h).(*Message)
		if msg.Priority > lastPriority {
			t.Errorf("Expected priority ordering, got %d after %d", msg.Priority, lastPriority)
		}
		lastPriority = msg.Priority
	}
	mu.Unlock()
}

// TestMessageHeapStress tests heap under stress conditions
func TestMessageHeapStress(t *testing.T) {
	h := &MessageHeap{}
	heap.Init(h)

	// Add many messages
	messageCount := 1000
	for i := 0; i < messageCount; i++ {
		msg := &Message{
			ID:        fmt.Sprintf("%d", i),
			Priority:  i % 10,
			Timestamp: time.Now().Add(time.Duration(i) * time.Millisecond),
		}
		heap.Push(h, msg)
	}

	// Verify length
	if h.Len() != messageCount {
		t.Errorf("Expected heap length %d, got %d", messageCount, h.Len())
	}

	// Pop all messages and verify ordering
	lastPriority := 999
	lastTimestamp := time.Time{}

	for h.Len() > 0 {
		msg := heap.Pop(h).(*Message)

		// Check priority ordering
		if msg.Priority > lastPriority {
			t.Errorf("Expected priority ordering, got %d after %d", msg.Priority, lastPriority)
		}

		// If same priority, check timestamp ordering
		if msg.Priority == lastPriority && msg.Timestamp.Before(lastTimestamp) {
			t.Errorf("Expected timestamp ordering for same priority, got %v before %v", msg.Timestamp, lastTimestamp)
		}

		lastPriority = msg.Priority
		lastTimestamp = msg.Timestamp
	}

	// Verify heap is empty
	if h.Len() != 0 {
		t.Errorf("Expected empty heap after popping all messages, got length %d", h.Len())
	}
}
