# Changelog

All notable changes to LightQueue will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Comprehensive examples directory with real-world use cases
- GitHub Actions CI/CD pipeline with automated testing
- GoReleaser configuration for automated releases
- Security scanning with Gosec
- Code coverage reporting
- Docker support for containerized deployments

### Changed
- Updated module path from `github.com/wanderwise/lightqueue` to `github.com/aetinerio/lightqueue`
- Enhanced documentation with detailed API reference
- Improved error handling and logging throughout the codebase

## [1.0.0] - 2024-12-19

### Added
- **Core Queue Implementation**
  - High-performance in-memory priority heap with SQLite persistence
  - Thread-safe operations with proper mutex synchronization
  - Message acknowledgment and retry logic with exponential backoff
  - Dead Letter Queue (DLQ) with auto-pruning and size limits
  - Configurable message TTL and automatic cleanup

- **Priority System**
  - Heap-based priority queue for message ordering
  - Priority degradation for retried messages
  - Configurable priority levels (1-10 scale)

- **Reliability Features**
  - Message persistence with SQLite WAL mode
  - Graceful shutdown with message recovery
  - Circuit breaker pattern for production resilience
  - Connection pooling for database operations
  - Memory management with configurable limits

- **Performance Optimizations**
  - Batch write operations for improved throughput
  - Configurable durability modes (full, normal, off)
  - Write buffering with configurable flush intervals
  - SQLite PRAGMA optimizations for production use
  - Periodic VACUUM operations to prevent database bloat

- **Monitoring & Statistics**
  - Real-time queue statistics (pending, processing, completed, failed)
  - Production-ready health monitoring
  - Performance metrics and benchmarking
  - Dead letter queue statistics

- **Configuration Options**
  - Flexible queue configuration with sensible defaults
  - Environment-based configuration support
  - Configurable retry policies and delays
  - Customizable buffer sizes and flush intervals

- **Examples & Documentation**
  - Basic usage examples
  - Real-world use cases (email service, analytics, image processing)
  - Durability configuration guide
  - Retry logic demonstrations
  - Comprehensive API documentation

### Technical Details
- **Language**: Go 1.21+
- **Dependencies**: SQLite3 (via go-sqlite3)
- **Thread Safety**: Full mutex protection for all operations
- **Storage**: SQLite with WAL mode and optimized PRAGMA settings
- **Performance**: Sub-millisecond message operations with batch persistence
- **Reliability**: ACID compliance with automatic recovery

### Use Cases
- **Game Event Processing**: Handle player events with priority levels
- **Email Services**: Reliable email delivery with retry logic
- **Image Processing**: Batch processing with priority queues
- **Analytics Collection**: High-volume event processing
- **AI/ML Training**: Job scheduling with resource allocation
- **Background Tasks**: Reliable task processing with persistence

### Production Features
- **Zero-downtime deployments** with graceful shutdown
- **Horizontal scaling** with multiple consumer workers
- **Fault tolerance** with automatic retry and dead letter handling
- **Resource management** with memory limits and connection pooling
- **Monitoring integration** with health checks and statistics
- **Docker support** for containerized deployments

## [0.9.0] - 2024-12-18

### Added
- Initial implementation of core queue functionality
- Basic SQLite persistence layer
- Simple priority handling
- Message acknowledgment system

### Changed
- Early development version with basic features

## [0.8.0] - 2024-12-17

### Added
- Initial project structure
- Basic Go module setup
- Core data structures and types

### Changed
- Project inception and initial architecture design

---

## Migration Guide

### From 0.9.0 to 1.0.0

The main breaking change is the module path update:

```go
// Old
import "github.com/wanderwise/lightqueue"

// New
import "github.com/aetinerio/lightqueue"
```

Update your `go.mod` file:
```bash
go mod edit -replace github.com/wanderwise/lightqueue=github.com/aetinerio/lightqueue@v1.0.0
go mod tidy
```

### Configuration Changes

New configuration options are available but backward compatible:

```go
// New options (optional)
config := &lightqueue.QueueConfig{
    // ... existing options ...
    
    // New durability options
    DurabilityMode: "normal", // "full", "normal", "off"
    WriteBufferSize: 1000,
    FlushOnPublish: false,
    EnableFsync: true,
    
    // New DLQ options
    DLQMaxSize: 10000,
    DLQMaxAge: 24 * time.Hour,
    DLQEnableAutoPrune: true,
    
    // New retry options
    RetryBaseDelay: 1 * time.Second,
    RetryMaxDelay: 5 * time.Minute,
    RetryMultiplier: 2.0,
    RetryJitter: 0.1,
    
    // New maintenance options
    VacuumInterval: 24 * time.Hour,
    EnableAutoVacuum: true,
}
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines on contributing to LightQueue.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
