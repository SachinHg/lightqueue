package lightqueue

import (
	"database/sql"
	"sync"
	"time"
)

// MessageStatus represents the current status of a message
type MessageStatus string

const (
	StatusPending    MessageStatus = "pending"
	StatusProcessing MessageStatus = "processing"
	StatusCompleted  MessageStatus = "completed"
	StatusFailed     MessageStatus = "failed"
	StatusRetry      MessageStatus = "retry"
	StatusScheduled  MessageStatus = "scheduled" // Scheduled for retry with backoff
)

// Message represents a queue message
type Message struct {
	ID          string        `json:"id"`
	Topic       string        `json:"topic"`
	Data        interface{}   `json:"data"`
	Priority    int           `json:"priority"` // Higher = more important
	Timestamp   time.Time     `json:"timestamp"`
	Attempts    int           `json:"attempts"`
	MaxAttempts int           `json:"max_attempts"`
	Status      MessageStatus `json:"status"`
	Consumer    string        `json:"consumer"` // Which consumer has it
	ExpiresAt   *time.Time    `json:"expires_at"`
	RetryAt     *time.Time    `json:"retry_at"` // When to retry (for exponential backoff)

	// Internal fields for heap operations
	index int `json:"-"`
}

// Consumer represents a message consumer
type Consumer struct {
	Name           string                   `json:"name"`
	Group          string                   `json:"group"`
	PendingEntries map[string]*PendingEntry `json:"pending_entries"`
	LastDelivered  string                   `json:"last_delivered"`
	mu             sync.RWMutex             `json:"-"`
}

// 🚀 PRODUCTION SCALING STRUCTURES

// WorkerPool manages concurrent message processing
type WorkerPool struct {
	workers  int
	workChan chan *Message
	stopChan chan struct{}
	wg       sync.WaitGroup
	active   bool
	mu       sync.RWMutex
}

// ConnectionPool manages database connections
type ConnectionPool struct {
	connections chan *sql.DB
	maxConn     int
	active      int
	mu          sync.RWMutex
}

// CircuitBreaker prevents cascade failures
type CircuitBreaker struct {
	failureThreshold int
	resetTimeout     time.Duration
	failureCount     int
	lastFailure      time.Time
	state            CircuitState
	mu               sync.RWMutex
}

// CircuitState represents circuit breaker state
type CircuitState string

const (
	CircuitClosed CircuitState = "closed" // Normal operation
	CircuitOpen   CircuitState = "open"   // Failing, reject requests
	CircuitHalf   CircuitState = "half"   // Testing recovery
)

// BatchProcessor handles message batching
type BatchProcessor struct {
	batchSize    int
	batchTimeout time.Duration
	batchChan    chan []*Message
	stopChan     chan struct{}
	wg           sync.WaitGroup
}

// HealthStatus represents queue health
type HealthStatus struct {
	Status    string           `json:"status"`
	Message   string           `json:"message"`
	Timestamp time.Time        `json:"timestamp"`
	Metrics   map[string]int64 `json:"metrics"`
	Errors    []string         `json:"errors"`
	Warnings  []string         `json:"warnings"`
}

// HealthMonitor tracks queue health and performance
type HealthMonitor struct {
	status        *HealthStatus
	lastCheck     time.Time
	checkInterval time.Duration
	stopChan      chan struct{}
	mu            sync.RWMutex
}

// MemoryManager controls memory usage and prevents OOM
type MemoryManager struct {
	maxMemoryMB int
	currentMB   int
	threshold   float64 // Warning threshold (0.8 = 80%)
	stopChan    chan struct{}
	mu          sync.RWMutex
}

// PendingEntry tracks pending messages for acknowledgment
type PendingEntry struct {
	MessageID     string    `json:"message_id"`
	Consumer      string    `json:"consumer"`
	DeliveryTime  time.Time `json:"delivery_time"`
	DeliveryCount int       `json:"delivery_count"`
}

// QueueStats represents queue statistics
type QueueStats struct {
	Name            string    `json:"name"`
	PendingCount    int       `json:"pending_count"`
	ProcessingCount int       `json:"processing_count"`
	CompletedCount  int       `json:"completed_count"`
	FailedCount     int       `json:"failed_count"`
	RetryCount      int       `json:"retry_count"`
	BufferSize      int       `json:"buffer_size"`
	ConsumerCount   int       `json:"consumer_count"`
	LastFlush       time.Time `json:"last_flush"`
	LastMessage     time.Time `json:"last_message"`
	TotalMessages   int       `json:"total_messages"`

	// 🚨 DEAD LETTER QUEUE STATISTICS
	DLQCount       int       `json:"dlq_count"`        // Current DLQ entries
	DLQTotalCount  int       `json:"dlq_total_count"`  // Total DLQ entries ever created
	DLQLastCleanup time.Time `json:"dlq_last_cleanup"` // Last DLQ cleanup time
	DLQPrunedCount int       `json:"dlq_pruned_count"` // Number of entries pruned
}

// QueueConfig holds queue configuration
type QueueConfig struct {
	Name          string        `json:"name"`
	DataDir       string        `json:"data_dir"`
	BufferSize    int           `json:"buffer_size"`
	FlushInterval time.Duration `json:"flush_interval"`
	MaxRetries    int           `json:"max_retries"`
	RetryDelay    time.Duration `json:"retry_delay"`
	MessageTTL    time.Duration `json:"message_ttl"`
	EnableMetrics bool          `json:"enable_metrics"`

	// 🚀 PRODUCTION SCALING CONFIGURATION
	WorkerPoolSize    int  `json:"worker_pool_size"`   // Number of concurrent workers
	MaxConnections    int  `json:"max_connections"`    // Max database connections
	BatchSize         int  `json:"batch_size"`         // Messages per batch
	MaxMemoryMB       int  `json:"max_memory_mb"`      // Memory limit in MB
	EnableCompression bool `json:"enable_compression"` // Compress message data
	AsyncOperations   bool `json:"async_operations"`   // Use async DB operations
	CircuitBreaker    bool `json:"circuit_breaker"`    // Enable circuit breaker
	HealthCheck       bool `json:"health_check"`       // Enable health monitoring

	// 🚨 DEAD LETTER QUEUE CONFIGURATION
	DLQMaxSize         int           `json:"dlq_max_size"`          // Max DLQ entries (0 = unlimited)
	DLQMaxAge          time.Duration `json:"dlq_max_age"`           // Max age for DLQ entries (0 = no expiry)
	DLQCleanupInterval time.Duration `json:"dlq_cleanup_interval"`  // How often to clean DLQ
	DLQEnableAutoPrune bool          `json:"dlq_enable_auto_prune"` // Enable automatic DLQ pruning

	// 🔄 RETRY CONFIGURATION
	RetryBaseDelay  time.Duration `json:"retry_base_delay"` // Base delay for exponential backoff
	RetryMaxDelay   time.Duration `json:"retry_max_delay"`  // Maximum retry delay
	RetryMultiplier float64       `json:"retry_multiplier"` // Exponential backoff multiplier
	RetryJitter     bool          `json:"retry_jitter"`     // Add jitter to prevent thundering herd

	// 🧹 MAINTENANCE CONFIGURATION
	VacuumInterval   time.Duration `json:"vacuum_interval"`    // How often to run VACUUM (0 = disabled)
	EnableAutoVacuum bool          `json:"enable_auto_vacuum"` // Enable automatic VACUUM

	// ⚡ DURABILITY CONFIGURATION
	DurabilityMode  string `json:"durability_mode"`   // "full", "normal", "off" - SQLite synchronous mode
	WriteBufferSize int    `json:"write_buffer_size"` // Size of write buffer before flush
	FlushOnPublish  bool   `json:"flush_on_publish"`  // Force flush on every publish (slower but safer)
	EnableFsync     bool   `json:"enable_fsync"`      // Enable fsync after writes (slower but safer)
}

// DefaultQueueConfig returns default configuration
func DefaultQueueConfig() *QueueConfig {
	return &QueueConfig{
		BufferSize:    100,
		FlushInterval: 5 * time.Second,
		MaxRetries:    3,
		RetryDelay:    1 * time.Minute,
		MessageTTL:    24 * time.Hour,
		EnableMetrics: true,

		// 🚀 PRODUCTION SCALING DEFAULTS
		WorkerPoolSize:    10,   // 10 concurrent workers
		MaxConnections:    25,   // 25 DB connections
		BatchSize:         50,   // 50 messages per batch
		MaxMemoryMB:       512,  // 512MB memory limit
		EnableCompression: true, // Enable compression
		AsyncOperations:   true, // Use async operations
		CircuitBreaker:    true, // Enable circuit breaker
		HealthCheck:       true, // Enable health monitoring

		// 🚨 DEAD LETTER QUEUE DEFAULTS
		DLQMaxSize:         1000,               // Max 1000 DLQ entries
		DLQMaxAge:          7 * 24 * time.Hour, // Keep DLQ entries for 7 days
		DLQCleanupInterval: 1 * time.Hour,      // Clean DLQ every hour
		DLQEnableAutoPrune: true,               // Enable automatic pruning

		// 🔄 RETRY DEFAULTS
		RetryBaseDelay:  1 * time.Second, // Start with 1 second delay
		RetryMaxDelay:   5 * time.Minute, // Max 5 minutes between retries
		RetryMultiplier: 2.0,             // Double delay each retry
		RetryJitter:     true,            // Add jitter to prevent thundering herd

		// 🧹 MAINTENANCE DEFAULTS
		VacuumInterval:   24 * time.Hour, // Run VACUUM daily
		EnableAutoVacuum: true,           // Enable automatic VACUUM

		// ⚡ DURABILITY DEFAULTS
		DurabilityMode:  "normal", // Good balance of speed vs durability
		WriteBufferSize: 1000,     // Buffer 1000 messages before flush
		FlushOnPublish:  false,    // Don't flush on every publish (better performance)
		EnableFsync:     false,    // Don't fsync every write (better performance)
	}
}
