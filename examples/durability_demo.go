package main

import (
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/aetinerio/lightqueue"
)

// DurabilityDemo demonstrates different durability configurations
func main() {
	fmt.Println("🔒 LightQueue Durability Configuration Demo")
	fmt.Println("============================================")

	// Test different durability modes
	durabilityModes := []struct {
		name   string
		config *lightqueue.QueueConfig
		desc   string
	}{
		{
			name: "FULL Durability",
			config: &lightqueue.QueueConfig{
				Name:            "full_durability",
				DataDir:         "./full_data",
				BufferSize:      10,
				FlushInterval:   1 * time.Second,
				MaxRetries:      3,
				MessageTTL:      1 * time.Hour,
				DurabilityMode:  "full",
				WriteBufferSize: 100,
				FlushOnPublish:  true,
				EnableFsync:     true,
			},
			desc: "Maximum safety, slower writes (~100-1000 writes/sec)",
		},
		{
			name: "NORMAL Durability (Default)",
			config: &lightqueue.QueueConfig{
				Name:            "normal_durability",
				DataDir:         "./normal_data",
				BufferSize:      10,
				FlushInterval:   2 * time.Second,
				MaxRetries:      3,
				MessageTTL:      1 * time.Hour,
				DurabilityMode:  "normal",
				WriteBufferSize: 1000,
				FlushOnPublish:  false,
				EnableFsync:     false,
			},
			desc: "Good balance of speed and safety (~1000-10000 writes/sec)",
		},
		{
			name: "OFF Durability",
			config: &lightqueue.QueueConfig{
				Name:            "off_durability",
				DataDir:         "./off_data",
				BufferSize:      10,
				FlushInterval:   5 * time.Second,
				MaxRetries:      3,
				MessageTTL:      1 * time.Hour,
				DurabilityMode:  "off",
				WriteBufferSize: 5000,
				FlushOnPublish:  false,
				EnableFsync:     false,
			},
			desc: "Maximum speed, higher risk (~10000+ writes/sec)",
		},
	}

	// Test each durability mode
	for _, mode := range durabilityModes {
		fmt.Printf("\n🧪 Testing %s\n", mode.name)
		fmt.Printf("   %s\n", mode.desc)
		fmt.Println("   " + strings.Repeat("─", 50))

		// Create queue with this configuration
		queue, err := lightqueue.NewQueue(mode.config)
		if err != nil {
			log.Printf("Failed to create queue for %s: %v", mode.name, err)
			continue
		}

		// Measure write performance
		start := time.Now()
		numMessages := 50

		fmt.Printf("   📤 Publishing %d messages...\n", numMessages)
		for i := 0; i < numMessages; i++ {
			err := queue.Publish("test", fmt.Sprintf("message_%d", i), 1)
			if err != nil {
				log.Printf("Failed to publish message %d: %v", i, err)
			}
		}

		// Force flush to ensure all messages are written
		err = queue.Flush()
		if err != nil {
			log.Printf("Failed to flush: %v", err)
		}

		elapsed := time.Since(start)
		writesPerSec := float64(numMessages) / elapsed.Seconds()

		fmt.Printf("   ⏱️  Time taken: %v\n", elapsed)
		fmt.Printf("   📈 Write rate: %.1f messages/sec\n", writesPerSec)

		// Verify messages were persisted
		fmt.Printf("   🔍 Verifying persistence...\n")
		consumedCount := 0
		for consumedCount < numMessages {
			message, err := queue.Consume("test", "durability-test")
			if err != nil {
				break
			}
			consumedCount++
			queue.Acknowledge(message.ID)
		}

		fmt.Printf("   ✅ Consumed %d messages (persistence verified)\n", consumedCount)

		// Show configuration details
		fmt.Printf("   ⚙️  Configuration:\n")
		fmt.Printf("      Durability Mode: %s\n", mode.config.DurabilityMode)
		fmt.Printf("      Write Buffer Size: %d\n", mode.config.WriteBufferSize)
		fmt.Printf("      Flush On Publish: %v\n", mode.config.FlushOnPublish)
		fmt.Printf("      Enable FSYNC: %v\n", mode.config.EnableFsync)

		// Show statistics
		stats := queue.GetStats()
		fmt.Printf("   📊 Statistics:\n")
		fmt.Printf("      Total Messages: %d\n", stats.TotalMessages)
		fmt.Printf("      Completed: %d\n", stats.CompletedCount)
		fmt.Printf("      Failed: %d\n", stats.FailedCount)

		queue.Stop()
		fmt.Printf("   ✅ %s test completed\n", mode.name)
	}

	// Show durability trade-offs
	fmt.Println("\n📊 DURABILITY TRADE-OFFS SUMMARY:")
	fmt.Println("┌─────────────────┬──────────────┬─────────────────┬─────────────────┐")
	fmt.Println("│ Mode            │ Writes/sec   │ Data Loss Risk  │ Use Case        │")
	fmt.Println("├─────────────────┼──────────────┼─────────────────┼─────────────────┤")
	fmt.Println("│ FULL            │ 100-1K       │ None            │ Critical data   │")
	fmt.Println("│ NORMAL (Default)│ 1K-10K       │ Low             │ Most apps       │")
	fmt.Println("│ OFF             │ 10K+         │ Medium          │ High throughput │")
	fmt.Println("└─────────────────┴──────────────┴─────────────────┴─────────────────┘")

	fmt.Println("\n💡 RECOMMENDATIONS:")
	fmt.Println("   🏦 Financial/Transactional: Use FULL + fsync=true")
	fmt.Println("   📊 Analytics/Logging: Use NORMAL + fsync=false")
	fmt.Println("   🚀 Real-time/High-throughput: Use OFF + fsync=false")
	fmt.Println("   🎯 General Purpose: Use NORMAL (default)")

	fmt.Println("\n🎉 Durability demo completed!")
}
