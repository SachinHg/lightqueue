package lightqueue

import (
	"container/heap"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// configureSQLiteForProduction configures SQLite with optimal settings for production use
func configureSQLiteForProduction(db *sql.DB) error {
	// 🚀 CRITICAL: Configure SQLite for production durability and performance
	// WAL mode is much faster but needs tuning
	// Full synchronous=FULL is safest but very slow
	// We want WAL + NORMAL as a good balance

	pragmaSettings := []string{
		"PRAGMA journal_mode=WAL",        // Enable WAL mode for better concurrency
		"PRAGMA synchronous=NORMAL",      // Good balance of speed vs durability
		"PRAGMA cache_size=10000",        // Increase cache size for better performance
		"PRAGMA temp_store=MEMORY",       // Store temp tables in memory
		"PRAGMA mmap_size=268435456",     // 256MB memory-mapped I/O
		"PRAGMA page_size=4096",          // Standard page size
		"PRAGMA auto_vacuum=INCREMENTAL", // Enable incremental vacuum
		"PRAGMA wal_autocheckpoint=1000", // Checkpoint WAL every 1000 pages
		"PRAGMA busy_timeout=30000",      // 30 second timeout for locked database
		"PRAGMA foreign_keys=ON",         // Enable foreign key constraints
		"PRAGMA optimize",                // Optimize database
	}

	// Apply PRAGMA settings
	for _, pragma := range pragmaSettings {
		if _, err := db.Exec(pragma); err != nil {
			log.Printf("Warning: failed to set PRAGMA %s: %v", pragma, err)
		} else {
			log.Printf("✅ Applied SQLite PRAGMA: %s", pragma)
		}
	}

	// Set connection limits for better performance
	db.SetMaxOpenConns(25)           // Allow up to 25 concurrent connections
	db.SetMaxIdleConns(5)            // Keep 5 idle connections
	db.SetConnMaxLifetime(time.Hour) // Recycle connections every hour

	log.Printf("✅ LightQueue: SQLite configured for production with WAL mode and optimized settings")
	return nil
}

// configureSQLiteDurability configures SQLite durability settings based on user preferences
func configureSQLiteDurability(db *sql.DB, durabilityMode string, enableFsync bool) error {
	// Map durability modes to SQLite synchronous settings
	var synchronousMode string
	switch durabilityMode {
	case "full":
		synchronousMode = "FULL" // Safest but slowest
	case "normal":
		synchronousMode = "NORMAL" // Good balance (default)
	case "off":
		synchronousMode = "OFF" // Fastest but least safe
	default:
		synchronousMode = "NORMAL" // Default to normal
	}

	// Apply synchronous mode
	if _, err := db.Exec(fmt.Sprintf("PRAGMA synchronous=%s", synchronousMode)); err != nil {
		return fmt.Errorf("failed to set synchronous mode: %v", err)
	}

	// Configure fsync behavior
	if enableFsync {
		if _, err := db.Exec("PRAGMA fullfsync=ON"); err != nil {
			log.Printf("Warning: failed to enable fullfsync: %v", err)
		}
	} else {
		if _, err := db.Exec("PRAGMA fullfsync=OFF"); err != nil {
			log.Printf("Warning: failed to disable fullfsync: %v", err)
		}
	}

	log.Printf("✅ LightQueue: SQLite durability configured - synchronous=%s, fsync=%v",
		synchronousMode, enableFsync)

	// Log durability trade-offs
	logDurabilityTradeoffs(durabilityMode, enableFsync)

	return nil
}

// logDurabilityTradeoffs logs the trade-offs for the chosen durability settings
func logDurabilityTradeoffs(durabilityMode string, enableFsync bool) {
	log.Printf("📊 DURABILITY TRADE-OFFS:")

	switch durabilityMode {
	case "full":
		log.Printf("   🔒 FULL durability: Maximum safety, slower writes")
		log.Printf("   ⚠️  Risk: None - all writes are fully committed to disk")
		log.Printf("   📈 Performance: ~100-1000 writes/sec (depending on hardware)")
	case "normal":
		log.Printf("   ⚖️  NORMAL durability: Good balance of speed and safety")
		log.Printf("   ⚠️  Risk: Low - may lose last few writes in crash")
		log.Printf("   📈 Performance: ~1000-10000 writes/sec")
	case "off":
		log.Printf("   🚀 OFF durability: Maximum speed, higher risk")
		log.Printf("   ⚠️  Risk: Medium - may lose recent writes in crash")
		log.Printf("   📈 Performance: ~10000+ writes/sec")
	}

	if enableFsync {
		log.Printf("   🔄 FSYNC enabled: Each write synced to disk (slower but safer)")
	} else {
		log.Printf("   ⚡ FSYNC disabled: Writes buffered (faster but less safe)")
	}

	log.Printf("   💡 TIP: Use 'normal' + fsync=false for most applications")
	log.Printf("   💡 TIP: Use 'full' + fsync=true for critical data")
}

// createQueueTable creates the queue messages table
func createQueueTable(db *sql.DB) error {
	// 🚀 CRITICAL: Configure SQLite for production durability and performance
	// WAL mode is much faster but needs tuning
	// Full synchronous=FULL is safest but very slow
	// We want WAL + NORMAL as a good balance

	pragmaSettings := []string{
		"PRAGMA journal_mode=WAL",        // Enable WAL mode for better concurrency
		"PRAGMA synchronous=NORMAL",      // Good balance of speed vs durability
		"PRAGMA cache_size=10000",        // Increase cache size for better performance
		"PRAGMA temp_store=MEMORY",       // Store temp tables in memory
		"PRAGMA mmap_size=268435456",     // 256MB memory-mapped I/O
		"PRAGMA page_size=4096",          // Standard page size
		"PRAGMA auto_vacuum=INCREMENTAL", // Enable incremental vacuum
		"PRAGMA wal_autocheckpoint=1000", // Checkpoint WAL every 1000 pages
		"PRAGMA busy_timeout=30000",      // 30 second timeout for locked database
		"PRAGMA foreign_keys=ON",         // Enable foreign key constraints
		"PRAGMA optimize",                // Optimize database
	}

	// Apply PRAGMA settings
	for _, pragma := range pragmaSettings {
		if _, err := db.Exec(pragma); err != nil {
			log.Printf("Warning: failed to set PRAGMA %s: %v", pragma, err)
		} else {
			log.Printf("✅ Applied SQLite PRAGMA: %s", pragma)
		}
	}

	// Create main table
	query := `
		CREATE TABLE IF NOT EXISTS queue_messages (
			id TEXT PRIMARY KEY,
			topic TEXT NOT NULL,
			data TEXT NOT NULL,
			priority INTEGER DEFAULT 0,
			timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			attempts INTEGER DEFAULT 0,
			max_attempts INTEGER DEFAULT 3,
			status TEXT DEFAULT 'pending',
			consumer TEXT,
			expires_at TIMESTAMP,
			retry_at TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)
	`

	_, err := db.Exec(query)
	if err != nil {
		return fmt.Errorf("failed to create queue_messages table: %v", err)
	}

	// Create indexes separately (SQLite doesn't support inline INDEX)
	indexes := []string{
		"CREATE INDEX IF NOT EXISTS idx_topic_status ON queue_messages(topic, status)",
		"CREATE INDEX IF NOT EXISTS idx_priority_timestamp ON queue_messages(priority DESC, timestamp ASC)",
		"CREATE INDEX IF NOT EXISTS idx_status_consumer ON queue_messages(status, consumer)",
		"CREATE INDEX IF NOT EXISTS idx_expires_at ON queue_messages(expires_at)",
		"CREATE INDEX IF NOT EXISTS idx_retry_at ON queue_messages(retry_at)",
		"CREATE INDEX IF NOT EXISTS idx_updated_at ON queue_messages(updated_at)",
	}

	for _, indexQuery := range indexes {
		_, err := db.Exec(indexQuery)
		if err != nil {
			return fmt.Errorf("failed to create index: %v", err)
		}
	}

	log.Printf("✅ LightQueue: Database table and indexes created with optimized SQLite settings")
	return nil
}

// loadFromDatabase loads existing messages into memory
func (q *Queue) loadFromDatabase() error {
	rows, err := q.db.Query(`
		SELECT id, topic, data, priority, timestamp, attempts, max_attempts, status, consumer, expires_at, retry_at
		FROM queue_messages
		WHERE status IN ('pending', 'retry', 'processing', 'scheduled')
		ORDER BY priority DESC, timestamp ASC
	`)
	if err != nil {
		return fmt.Errorf("failed to query messages: %v", err)
	}
	defer rows.Close()

	for rows.Next() {
		var msg Message
		var dataStr string
		var expiresAt sql.NullTime
		var retryAt sql.NullTime
		var attempts sql.NullInt64
		var maxAttempts sql.NullInt64

		err := rows.Scan(
			&msg.ID, &msg.Topic, &dataStr, &msg.Priority,
			&msg.Timestamp, &attempts, &maxAttempts, &msg.Status, &msg.Consumer, &expiresAt, &retryAt,
		)
		if err != nil {
			log.Printf("Failed to scan message: %v", err)
			continue
		}

		// Handle NULL values for attempts and max_attempts
		if attempts.Valid {
			msg.Attempts = int(attempts.Int64)
		} else {
			msg.Attempts = 0
		}

		if maxAttempts.Valid {
			msg.MaxAttempts = int(maxAttempts.Int64)
		} else {
			msg.MaxAttempts = 3
		}

		// Parse data
		if err := json.Unmarshal([]byte(dataStr), &msg.Data); err != nil {
			log.Printf("Failed to parse message data: %v", err)
			continue
		}

		// Set expires_at if not null
		if expiresAt.Valid {
			msg.ExpiresAt = &expiresAt.Time
		}

		// Set retry_at if not null
		if retryAt.Valid {
			msg.RetryAt = &retryAt.Time
		}

		// Check if message has expired
		if msg.ExpiresAt != nil && time.Now().After(*msg.ExpiresAt) {
			// Move expired message to dead letter
			go q.moveToDeadLetterWithMessage(&msg, "expired")
			continue
		}

		// Handle different message statuses
		if msg.Status == StatusProcessing {
			// Restore processing message to consumedMessages
			q.consumedMessages[msg.ID] = &msg
			q.stats.ProcessingCount++
		} else if msg.Status == StatusScheduled {
			// Scheduled messages are not loaded into memory heap
			// They will be processed by the retry scheduler
			q.stats.PendingCount++
		} else {
			// Add pending/retry messages to memory heap
			heap.Push(q.messages, &msg)
			q.stats.PendingCount++
		}

		// Update statistics
		q.stats.TotalMessages++
		if msg.Timestamp.After(q.stats.LastMessage) {
			q.stats.LastMessage = msg.Timestamp
		}
	}

	return nil
}

// updateMessageStatus updates message status in database
func (q *Queue) updateMessageStatus(messageID string, status MessageStatus, consumer string) error {
	query := `
		UPDATE queue_messages 
		SET status = ?, consumer = ?, attempts = (
			SELECT attempts FROM queue_messages WHERE id = ?
		) + ?
		WHERE id = ?
	`

	var attemptsIncrement int
	if status == StatusRetry {
		attemptsIncrement = 1
	}

	_, err := q.db.Exec(query, status, consumer, attemptsIncrement, messageID, messageID)
	if err != nil {
		return fmt.Errorf("failed to update message status: %v", err)
	}

	return nil
}

// updateMessageStatusWithRetry updates message status with retry time
func (q *Queue) updateMessageStatusWithRetry(messageID string, status MessageStatus, consumer string, retryAt *time.Time) error {
	query := `
		UPDATE queue_messages 
		SET status = ?, consumer = ?, retry_at = ?, updated_at = ?
		WHERE id = ?
	`

	_, err := q.db.Exec(query, status, consumer, retryAt, time.Now(), messageID)
	if err != nil {
		return fmt.Errorf("failed to update message status with retry: %v", err)
	}

	return nil
}

// moveToDeadLetterWithMessage moves a failed message to dead letter queue using the message data directly
func (q *Queue) moveToDeadLetterWithMessage(message *Message, reason string) error {
	log.Printf("Starting moveToDeadLetterWithMessage for message %s with reason: %s", message.ID, reason)

	// Create dead letter directory
	deadLetterDir := filepath.Join(q.config.DataDir, "dead_letter")
	if err := os.MkdirAll(deadLetterDir, 0755); err != nil {
		log.Printf("Failed to create dead letter directory: %v", err)
		return fmt.Errorf("failed to create dead letter directory: %v", err)
	}

	log.Printf("Dead letter directory created/verified: %s", deadLetterDir)

	// 🚨 Check DLQ size limit before adding new entry
	if q.config.DLQMaxSize > 0 {
		currentCount, err := q.getDeadLetterQueueCount()
		if err != nil {
			log.Printf("Warning: failed to get DLQ count: %v", err)
		} else if currentCount >= q.config.DLQMaxSize {
			// DLQ is at capacity, clean up oldest entries first
			log.Printf("DLQ at capacity (%d/%d), cleaning up oldest entries", currentCount, q.config.DLQMaxSize)
			if err := q.cleanupDeadLetterQueue(); err != nil {
				log.Printf("Warning: failed to cleanup DLQ before adding new entry: %v", err)
			}
		}
	}

	// Create dead letter entry
	deadLetterEntry := struct {
		Message
		DeadLetterReason string    `json:"dead_letter_reason"`
		DeadLetterTime   time.Time `json:"dead_letter_time"`
	}{
		Message:          *message,
		DeadLetterReason: reason,
		DeadLetterTime:   time.Now(),
	}

	// Write to dead letter file
	deadLetterFile := filepath.Join(deadLetterDir, fmt.Sprintf("%s_%s.json", message.ID, time.Now().Format("20060102_150405")))
	deadLetterData, _ := json.Marshal(deadLetterEntry)

	log.Printf("Writing dead letter file: %s", deadLetterFile)

	if err := os.WriteFile(deadLetterFile, deadLetterData, 0644); err != nil {
		log.Printf("Failed to write dead letter file: %v", err)
		return fmt.Errorf("failed to write dead letter file: %v", err)
	}

	log.Printf("Successfully wrote dead letter file: %s", deadLetterFile)

	// Update DLQ statistics
	q.mu.Lock()
	q.stats.DLQTotalCount++
	q.mu.Unlock()

	// Remove from database if it exists there
	_, err := q.db.Exec("DELETE FROM queue_messages WHERE id = ?", message.ID)
	if err != nil {
		// Ignore error - message might not be in database yet
		log.Printf("Note: message %s not found in database for deletion: %v", message.ID, err)
	}

	log.Printf("Moved message %s to dead letter queue: %s", message.ID, reason)
	return nil
}

// moveToDeadLetter moves a failed message to dead letter queue
func (q *Queue) moveToDeadLetter(messageID string, reason string) error {
	// Create dead letter directory
	deadLetterDir := filepath.Join(q.config.DataDir, "dead_letter")
	if err := os.MkdirAll(deadLetterDir, 0755); err != nil {
		return fmt.Errorf("failed to create dead letter directory: %v", err)
	}

	// Get message from database
	var msg Message
	var dataStr string
	var expiresAt sql.NullTime

	err := q.db.QueryRow(`
		SELECT id, topic, data, priority, timestamp, attempts, max_attempts, status, consumer, expires_at
		FROM queue_messages WHERE id = ?
	`, messageID).Scan(
		&msg.ID, &msg.Topic, &dataStr, &msg.Priority,
		&msg.Timestamp, &msg.Attempts, &msg.MaxAttempts, &msg.Status, &msg.Consumer, &expiresAt,
	)
	if err != nil {
		return fmt.Errorf("failed to get message for dead letter: %v", err)
	}

	// Parse data
	if err := json.Unmarshal([]byte(dataStr), &msg.Data); err != nil {
		return fmt.Errorf("failed to parse message data: %v", err)
	}

	// Set expires_at if not null
	if expiresAt.Valid {
		msg.ExpiresAt = &expiresAt.Time
	}

	// Create dead letter entry
	deadLetterEntry := struct {
		Message
		DeadLetterReason string    `json:"dead_letter_reason"`
		DeadLetterTime   time.Time `json:"dead_letter_time"`
	}{
		Message:          msg,
		DeadLetterReason: reason,
		DeadLetterTime:   time.Now(),
	}

	// Write to dead letter file
	deadLetterFile := filepath.Join(deadLetterDir, fmt.Sprintf("%s_%s.json", messageID, time.Now().Format("20060102_150405")))
	deadLetterData, _ := json.Marshal(deadLetterEntry)

	if err := os.WriteFile(deadLetterFile, deadLetterData, 0644); err != nil {
		return fmt.Errorf("failed to write dead letter file: %v", err)
	}

	// Remove from database
	_, err = q.db.Exec("DELETE FROM queue_messages WHERE id = ?", messageID)
	if err != nil {
		return fmt.Errorf("failed to remove message from database: %v", err)
	}

	log.Printf("Moved message %s to dead letter queue: %s", messageID, reason)
	return nil
}

// CleanupExpiredMessages removes expired messages from database and moves them to dead letter
func (q *Queue) CleanupExpiredMessages() error {
	now := time.Now()

	// First, check in-memory heap for expired messages
	q.mu.Lock()
	var expiredInMemory []*Message
	var indicesToRemove []int

	// Find expired messages and their indices
	for i, msg := range *q.messages {
		if msg.ExpiresAt != nil && msg.ExpiresAt.Before(now) {
			expiredInMemory = append(expiredInMemory, msg)
			indicesToRemove = append(indicesToRemove, i)
		}
	}

	// Remove expired messages from heap (in reverse order to maintain indices)
	for i := len(indicesToRemove) - 1; i >= 0; i-- {
		heap.Remove(q.messages, indicesToRemove[i])
		q.stats.PendingCount--
	}
	q.mu.Unlock()

	// Move expired in-memory messages to dead letter (synchronously for cleanup)
	for _, msg := range expiredInMemory {
		if err := q.moveToDeadLetterWithMessage(msg, "expired"); err != nil {
			log.Printf("Failed to move expired in-memory message to dead letter: %v", err)
		}
	}

	// 🚀 OPTIMIZED: Use batch processing to avoid large DELETE operations
	const batchSize = 100
	offset := 0

	for {
		// Get expired messages in batches
		query := `
			SELECT id, topic, data, priority, timestamp, attempts, max_attempts, status, consumer, expires_at, retry_at
			FROM queue_messages 
			WHERE expires_at IS NOT NULL AND expires_at < ?
			ORDER BY expires_at ASC
			LIMIT ? OFFSET ?
		`

		rows, err := q.db.Query(query, now, batchSize, offset)
		if err != nil {
			return fmt.Errorf("failed to query expired messages: %v", err)
		}

		var batchMessages []Message
		for rows.Next() {
			var msg Message
			var dataStr string
			var expiresAt sql.NullTime
			var retryAt sql.NullTime
			var attempts sql.NullInt64
			var maxAttempts sql.NullInt64

			err := rows.Scan(
				&msg.ID, &msg.Topic, &dataStr, &msg.Priority,
				&msg.Timestamp, &attempts, &maxAttempts, &msg.Status, &msg.Consumer, &expiresAt, &retryAt,
			)
			if err != nil {
				log.Printf("Failed to scan expired message: %v", err)
				continue
			}

			// Handle NULL values
			if attempts.Valid {
				msg.Attempts = int(attempts.Int64)
			}
			if maxAttempts.Valid {
				msg.MaxAttempts = int(maxAttempts.Int64)
			}
			if expiresAt.Valid {
				msg.ExpiresAt = &expiresAt.Time
			}
			if retryAt.Valid {
				msg.RetryAt = &retryAt.Time
			}

			// Parse data
			if err := json.Unmarshal([]byte(dataStr), &msg.Data); err != nil {
				log.Printf("Failed to parse expired message data: %v", err)
				continue
			}

			batchMessages = append(batchMessages, msg)
		}
		rows.Close()

		// If no messages in this batch, we're done
		if len(batchMessages) == 0 {
			break
		}

		// Process batch messages
		for _, msg := range batchMessages {
			if err := q.moveToDeadLetterWithMessage(&msg, "expired"); err != nil {
				log.Printf("Failed to move expired message to dead letter: %v", err)
			}
		}

		// If we got fewer messages than batch size, we're done
		if len(batchMessages) < batchSize {
			break
		}

		offset += batchSize
	}

	return nil
}

// getSQLiteStats returns SQLite performance statistics
func (q *Queue) getSQLiteStats() map[string]interface{} {
	stats := make(map[string]interface{})

	// Get WAL file size
	var walSize int64
	if err := q.db.QueryRow("PRAGMA wal_checkpoint(PASSIVE)").Scan(&walSize); err == nil {
		stats["wal_size"] = walSize
	}

	// Get page count
	var pageCount int64
	if err := q.db.QueryRow("PRAGMA page_count").Scan(&pageCount); err == nil {
		stats["page_count"] = pageCount
	}

	// Get cache size
	var cacheSize int64
	if err := q.db.QueryRow("PRAGMA cache_size").Scan(&cacheSize); err == nil {
		stats["cache_size"] = cacheSize
	}

	// Get journal mode
	var journalMode string
	if err := q.db.QueryRow("PRAGMA journal_mode").Scan(&journalMode); err == nil {
		stats["journal_mode"] = journalMode
	}

	// Get synchronous mode
	var synchronous string
	if err := q.db.QueryRow("PRAGMA synchronous").Scan(&synchronous); err == nil {
		stats["synchronous"] = synchronous
	}

	return stats
}

// checkpointWAL performs a WAL checkpoint to improve performance
func (q *Queue) checkpointWAL() error {
	// Perform WAL checkpoint to merge WAL file back to main database
	_, err := q.db.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	if err != nil {
		log.Printf("Warning: WAL checkpoint failed: %v", err)
		return err
	}

	// Log checkpoint completion
	log.Printf("✅ LightQueue: WAL checkpoint completed")
	return nil
}

// getMessageCount returns count of messages by status
func (q *Queue) getMessageCount(status MessageStatus) (int, error) {
	var count int
	query := "SELECT COUNT(*) FROM queue_messages WHERE status = ?"

	err := q.db.QueryRow(query, status).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to get message count: %v", err)
	}

	return count, nil
}

// getMessageByID retrieves a message by ID from database
func (q *Queue) getMessageByID(messageID string) (*Message, error) {
	var msg Message
	var dataStr string
	var expiresAt sql.NullTime
	var attempts sql.NullInt64
	var maxAttempts sql.NullInt64

	err := q.db.QueryRow(`
		SELECT id, topic, data, priority, timestamp, attempts, max_attempts, status, consumer, expires_at
		FROM queue_messages WHERE id = ?
	`, messageID).Scan(
		&msg.ID, &msg.Topic, &dataStr, &msg.Priority,
		&msg.Timestamp, &attempts, &maxAttempts, &msg.Status, &msg.Consumer, &expiresAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to get message: %v", err)
	}

	// Handle NULL values for attempts and max_attempts
	if attempts.Valid {
		msg.Attempts = int(attempts.Int64)
	} else {
		msg.Attempts = 0
	}

	if maxAttempts.Valid {
		msg.MaxAttempts = int(maxAttempts.Int64)
	} else {
		msg.MaxAttempts = 3
	}

	// Parse data
	if err := json.Unmarshal([]byte(dataStr), &msg.Data); err != nil {
		return nil, fmt.Errorf("failed to parse message data: %v", err)
	}

	// Set expires_at if not null
	if expiresAt.Valid {
		msg.ExpiresAt = &expiresAt.Time
	}

	return &msg, nil
}

// 🚨 DEAD LETTER QUEUE MANAGEMENT

// cleanupDeadLetterQueue removes old DLQ entries based on age and size limits
func (q *Queue) cleanupDeadLetterQueue() error {
	if !q.config.DLQEnableAutoPrune {
		return nil // Auto-pruning disabled
	}

	deadLetterDir := filepath.Join(q.config.DataDir, "dead_letter")
	if _, err := os.Stat(deadLetterDir); os.IsNotExist(err) {
		return nil // No DLQ directory exists
	}

	// Get all DLQ files
	files, err := filepath.Glob(filepath.Join(deadLetterDir, "*.json"))
	if err != nil {
		return fmt.Errorf("failed to list DLQ files: %v", err)
	}

	if len(files) == 0 {
		return nil // No DLQ files
	}

	var filesToDelete []string
	now := time.Now()
	cutoffTime := now.Add(-q.config.DLQMaxAge)

	// Check each file for age and collect files to delete
	for _, file := range files {
		info, err := os.Stat(file)
		if err != nil {
			log.Printf("Warning: failed to stat DLQ file %s: %v", file, err)
			continue
		}

		// Check age-based deletion
		if q.config.DLQMaxAge > 0 && info.ModTime().Before(cutoffTime) {
			filesToDelete = append(filesToDelete, file)
			continue
		}
	}

	// Check size-based deletion if needed
	if q.config.DLQMaxSize > 0 && len(files) > q.config.DLQMaxSize {
		// Sort files by modification time (oldest first)
		sort.Slice(files, func(i, j int) bool {
			infoI, _ := os.Stat(files[i])
			infoJ, _ := os.Stat(files[j])
			return infoI.ModTime().Before(infoJ.ModTime())
		})

		// Delete oldest files to get under the limit
		filesToDeleteCount := len(files) - q.config.DLQMaxSize
		for i := 0; i < filesToDeleteCount; i++ {
			filesToDelete = append(filesToDelete, files[i])
		}
	}

	// Delete files
	deletedCount := 0
	for _, file := range filesToDelete {
		if err := os.Remove(file); err != nil {
			log.Printf("Warning: failed to delete DLQ file %s: %v", file, err)
		} else {
			deletedCount++
		}
	}

	// Update statistics
	q.mu.Lock()
	q.stats.DLQPrunedCount += deletedCount
	q.stats.DLQLastCleanup = now
	q.mu.Unlock()

	if deletedCount > 0 {
		log.Printf("✅ LightQueue: Cleaned up %d DLQ entries (age limit: %v, size limit: %d)",
			deletedCount, q.config.DLQMaxAge, q.config.DLQMaxSize)
	}

	return nil
}

// getDeadLetterQueueCount returns the current number of DLQ entries
func (q *Queue) getDeadLetterQueueCount() (int, error) {
	deadLetterDir := filepath.Join(q.config.DataDir, "dead_letter")
	if _, err := os.Stat(deadLetterDir); os.IsNotExist(err) {
		return 0, nil // No DLQ directory exists
	}

	files, err := filepath.Glob(filepath.Join(deadLetterDir, "*.json"))
	if err != nil {
		return 0, fmt.Errorf("failed to count DLQ files: %v", err)
	}

	return len(files), nil
}

// getDeadLetterQueueStats returns detailed DLQ statistics
func (q *Queue) getDeadLetterQueueStats() map[string]interface{} {
	stats := make(map[string]interface{})

	count, err := q.getDeadLetterQueueCount()
	if err != nil {
		stats["error"] = err.Error()
		return stats
	}

	stats["current_count"] = count
	stats["max_size"] = q.config.DLQMaxSize
	stats["max_age"] = q.config.DLQMaxAge.String()
	stats["cleanup_interval"] = q.config.DLQCleanupInterval.String()
	stats["auto_prune_enabled"] = q.config.DLQEnableAutoPrune
	stats["last_cleanup"] = q.stats.DLQLastCleanup
	stats["total_pruned"] = q.stats.DLQPrunedCount

	return stats
}
