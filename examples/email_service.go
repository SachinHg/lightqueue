package main

import (
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/aetinerio/lightqueue"
)

// EmailJob represents an email to be sent
type EmailJob struct {
	To       string `json:"to"`
	Subject  string `json:"subject"`
	Body     string `json:"body"`
	Template string `json:"template"`
}

// EmailService demonstrates a real-world email service using LightQueue
func main() {
	fmt.Println("📧 LightQueue Email Service Example")
	fmt.Println("====================================")

	// Create email service queue configuration
	config := &lightqueue.QueueConfig{
		Name:          "email_service",
		DataDir:       "./email_data",
		BufferSize:    50,
		FlushInterval: 5 * time.Second,
		MaxRetries:    5, // Important for email delivery
		MessageTTL:    24 * time.Hour,
		EnableMetrics: true,
	}

	// Create and start queue
	queue, err := lightqueue.NewQueue(config)
	if err != nil {
		log.Fatal("Failed to create email queue:", err)
	}
	defer queue.Stop()

	fmt.Println("✅ Email service queue created")

	// Simulate different types of emails with different priorities
	fmt.Println("\n📤 Queueing emails...")

	emails := []EmailJob{
		// High priority: Password reset
		{To: "user@example.com", Subject: "Password Reset", Template: "password_reset", Body: "Click here to reset your password"},
		// High priority: Security alert
		{To: "admin@example.com", Subject: "Security Alert", Template: "security_alert", Body: "Unusual login detected"},
		// Medium priority: Order confirmation
		{To: "customer@example.com", Subject: "Order Confirmation", Template: "order_confirm", Body: "Your order #12345 has been confirmed"},
		// Medium priority: Payment receipt
		{To: "customer@example.com", Subject: "Payment Receipt", Template: "payment_receipt", Body: "Payment of $99.99 received"},
		// Low priority: Newsletter
		{To: "subscriber@example.com", Subject: "Weekly Newsletter", Template: "newsletter", Body: "Check out this week's updates"},
		// Low priority: Marketing
		{To: "user@example.com", Subject: "Special Offer", Template: "marketing", Body: "20% off your next purchase"},
	}

	// Queue emails with appropriate priorities
	for i, email := range emails {
		priority := determineEmailPriority(email.Template)
		err := queue.Publish("emails", email, priority)
		if err != nil {
			log.Printf("Failed to queue email: %v", err)
		} else {
			fmt.Printf("  📨 Queued: [%s] %s (priority: %d)\n", email.Template, email.Subject, priority)
		}

		// Add some delay to simulate real-world queuing
		time.Sleep(100 * time.Millisecond)
	}

	// Start email workers
	fmt.Println("\n👷 Starting email workers...")

	numWorkers := 3
	for i := 0; i < numWorkers; i++ {
		go emailWorker(queue, fmt.Sprintf("email-worker-%d", i))
	}

	// Let workers process emails
	fmt.Println("⏳ Processing emails...")
	time.Sleep(10 * time.Second)

	// Show final statistics
	fmt.Println("\n📊 Email Service Statistics:")
	stats := queue.GetStats()
	fmt.Printf("  📈 Total Emails: %d\n", stats.TotalMessages)
	fmt.Printf("  ⏳ Pending: %d\n", stats.PendingCount)
	fmt.Printf("  🔄 Processing: %d\n", stats.ProcessingCount)
	fmt.Printf("  ✅ Sent: %d\n", stats.CompletedCount)
	fmt.Printf("  ❌ Failed: %d\n", stats.FailedCount)
	fmt.Printf("  🔁 Retries: %d\n", stats.RetryCount)

	fmt.Println("\n🎉 Email service example completed!")
}

// emailWorker processes emails from the queue
func emailWorker(queue *lightqueue.Queue, workerID string) {
	fmt.Printf("  🚀 Worker %s started\n", workerID)

	for {
		message, err := queue.Consume("emails", workerID)
		if err != nil {
			// No messages available, wait a bit
			time.Sleep(500 * time.Millisecond)
			continue
		}

		// Type assert to EmailJob
		emailJob, ok := message.Data.(map[string]interface{})
		if !ok {
			log.Printf("Worker %s: Invalid email job format", workerID)
			queue.Reject(message.ID, "invalid format")
			continue
		}

		// Extract email details
		to := emailJob["to"].(string)
		subject := emailJob["subject"].(string)
		template := emailJob["template"].(string)

		fmt.Printf("  📧 Worker %s processing: [%s] %s -> %s\n", workerID, template, subject, to)

		// Simulate email sending with random success/failure
		success := simulateEmailSending(to, subject, template)

		if success {
			fmt.Printf("  ✅ Worker %s sent email successfully\n", workerID)
			queue.Acknowledge(message.ID)
		} else {
			fmt.Printf("  ❌ Worker %s failed to send email (will retry)\n", workerID)
			queue.Reject(message.ID, "SMTP error")
		}

		// Simulate processing time
		time.Sleep(time.Duration(rand.Intn(1000)+500) * time.Millisecond)
	}
}

// determineEmailPriority assigns priority based on email type
func determineEmailPriority(template string) int {
	switch template {
	case "password_reset", "security_alert":
		return 10 // Critical
	case "order_confirm", "payment_receipt":
		return 7 // High priority
	case "newsletter", "marketing":
		return 3 // Low priority
	default:
		return 5 // Medium priority
	}
}

// simulateEmailSending simulates email sending with random success/failure
func simulateEmailSending(to, subject, template string) bool {
	// Simulate 90% success rate
	success := rand.Float32() < 0.9

	// Simulate network delay
	time.Sleep(time.Duration(rand.Intn(200)+100) * time.Millisecond)

	return success
}
