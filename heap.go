package lightqueue

import (
	"container/heap"
)

// MessageHeap implements heap.Interface for priority queue
type MessageHeap []*Message

func (h MessageHeap) Len() int { return len(h) }

func (h MessageHeap) Less(i, j int) bool {
	// Higher priority first, then older timestamp
	if h[i].Priority != h[j].Priority {
		return h[i].Priority > h[j].Priority
	}
	return h[i].Timestamp.Before(h[j].Timestamp)
}

func (h MessageHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *MessageHeap) Push(x interface{}) {
	n := len(*h)
	item := x.(*Message)
	item.index = n
	*h = append(*h, item)
}

func (h *MessageHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*h = old[0 : n-1]
	return item
}

// Peek returns the highest priority message without removing it
func (h MessageHeap) Peek() *Message {
	if len(h) == 0 {
		return nil
	}
	return h[0]
}

// RemoveByID removes a message by ID
func (h *MessageHeap) RemoveByID(id string) bool {
	for i, msg := range *h {
		if msg.ID == id {
			heap.Remove(h, i)
			return true
		}
	}
	return false
}

// FindByID finds a message by ID without removing it
func (h MessageHeap) FindByID(id string) *Message {
	for _, msg := range h {
		if msg.ID == id {
			return msg
		}
	}
	return nil
}

// UpdatePriority updates the priority of a message and reorders the heap
func (h *MessageHeap) UpdatePriority(id string, newPriority int) bool {
	for _, msg := range *h {
		if msg.ID == id {
			msg.Priority = newPriority
			heap.Fix(h, msg.index)
			return true
		}
	}
	return false
}
