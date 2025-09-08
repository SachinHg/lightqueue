# LightQueue Durability Configuration

## Overview

LightQueue provides configurable durability settings to balance between **performance** and **data safety**. This document explains the trade-offs and helps you choose the right configuration for your use case.

## Durability Modes

### 🔒 FULL Durability (`durability_mode: "full"`)

**Best for:** Critical data that cannot be lost
**Performance:** ~100-1000 writes/sec
**Risk:** None - all writes are fully committed to disk

```go
config := &lightqueue.QueueConfig{
    DurabilityMode: "full",
    EnableFsync:    true,
    FlushOnPublish: true,
}
```

**What happens:**
- Every write is immediately synced to disk
- No data loss even in power failures
- Slowest but safest option

### ⚖️ NORMAL Durability (`durability_mode: "normal"`) - **DEFAULT**

**Best for:** Most applications (recommended)
**Performance:** ~1000-10000 writes/sec
**Risk:** Low - may lose last few writes in crash

```go
config := &lightqueue.QueueConfig{
    DurabilityMode: "normal",
    EnableFsync:    false,
    FlushOnPublish: false,
}
```

**What happens:**
- Writes are buffered and flushed periodically
- Good balance of speed and safety
- May lose recent writes in system crash

### 🚀 OFF Durability (`durability_mode: "off"`)

**Best for:** High-throughput, non-critical data
**Performance:** ~10000+ writes/sec
**Risk:** Medium - may lose recent writes in crash

```go
config := &lightqueue.QueueConfig{
    DurabilityMode: "off",
    EnableFsync:    false,
    FlushOnPublish: false,
}
```

**What happens:**
- Writes are heavily buffered
- Fastest but least safe option
- May lose recent writes in system crash

## Configuration Options

### `DurabilityMode`
- **`"full"`** - Maximum safety, slower writes
- **`"normal"`** - Good balance (default)
- **`"off"`** - Maximum speed, higher risk

### `EnableFsync`
- **`true`** - Each write synced to disk (slower but safer)
- **`false`** - Writes buffered (faster but less safe)

### `FlushOnPublish`
- **`true`** - Force flush on every publish (slower but safer)
- **`false`** - Buffer writes and flush periodically (faster)

### `WriteBufferSize`
- **Default:** 1000 messages
- **Higher values:** Better performance, more memory usage
- **Lower values:** More frequent flushes, less memory usage

## Performance Comparison

| Configuration | Writes/sec | Memory Usage | Data Loss Risk |
|---------------|------------|--------------|----------------|
| `full` + `fsync=true` | 100-1K | Low | None |
| `normal` + `fsync=false` | 1K-10K | Medium | Low |
| `off` + `fsync=false` | 10K+ | High | Medium |

## Use Case Recommendations

### 🏦 Financial/Transactional Data
```go
config := &lightqueue.QueueConfig{
    DurabilityMode: "full",
    EnableFsync:    true,
    FlushOnPublish: true,
    WriteBufferSize: 100, // Small buffer for immediate flushing
}
```

### 📊 Analytics/Logging
```go
config := &lightqueue.QueueConfig{
    DurabilityMode: "normal",
    EnableFsync:    false,
    FlushOnPublish: false,
    WriteBufferSize: 5000, // Large buffer for high throughput
}
```

### 🚀 Real-time/High-throughput
```go
config := &lightqueue.QueueConfig{
    DurabilityMode: "off",
    EnableFsync:    false,
    FlushOnPublish: false,
    WriteBufferSize: 10000, // Very large buffer
}
```

### 🎯 General Purpose (Default)
```go
config := lightqueue.DefaultQueueConfig()
// Uses: normal + fsync=false + flush_on_publish=false + buffer_size=1000
```

## SQLite Under the Hood

LightQueue uses SQLite with these optimizations:

- **WAL Mode:** Better concurrency and performance
- **Memory-mapped I/O:** Faster disk access
- **Connection pooling:** Reduced connection overhead
- **Batch writes:** Reduced SQLite calls
- **Indexed queries:** Faster lookups

## Monitoring

LightQueue provides statistics to monitor performance:

```go
stats := queue.GetProductionStats()
fmt.Printf("Buffer size: %d\n", stats["queue_stats"].(*lightqueue.QueueStats).BufferSize)
fmt.Printf("Last flush: %v\n", stats["queue_stats"].(*lightqueue.QueueStats).LastFlush)
```

## Best Practices

1. **Start with defaults** - `normal` durability is good for most cases
2. **Monitor your needs** - Use statistics to tune buffer sizes
3. **Test failure scenarios** - Understand what data you might lose
4. **Use appropriate settings** - Don't over-engineer for non-critical data
5. **Consider your infrastructure** - SSDs vs HDDs, network storage, etc.

## Troubleshooting

### High Memory Usage
- Reduce `WriteBufferSize`
- Enable `FlushOnPublish` for more frequent flushes

### Slow Performance
- Increase `WriteBufferSize`
- Use `durability_mode: "off"` for non-critical data
- Disable `EnableFsync`

### Data Loss Concerns
- Use `durability_mode: "full"`
- Enable `EnableFsync`
- Enable `FlushOnPublish`

## Migration

To change durability settings on an existing queue:

1. Stop the queue
2. Update configuration
3. Restart the queue

**Note:** Changing durability settings doesn't affect existing data, only new writes.
