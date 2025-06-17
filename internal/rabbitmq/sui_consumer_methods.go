package rabbitmq

import (
	"log"
	"time"

	"github.com/poet-crypto/cryptocontroller/internal/sui"
)

// SetMonitor sets the Sui monitor for payment validation
func (c *SuiConsumer) SetMonitor(monitor SuiMonitor) {
	c.monitorMu.Lock()
	defer c.monitorMu.Unlock()
	c.monitor = monitor
	log.Println("Sui monitor set for RabbitMQ consumer")
}

// UpdateTransactionHandler - improved version of handleTransactionNotification
func (c *SuiConsumer) handleTransactionNotificationWithValidation(notification TransactionNotification) error {
	log.Printf("✅ Processing transaction notification: %s (tx: %s)", notification.PaymentID, notification.TransactionHash)

	// ✅ CRITICAL: Add to monitor for validation when PaymentComplete event arrives
	c.monitorMu.RLock()
	monitor := c.monitor
	c.monitorMu.RUnlock()

	if monitor == nil {
		log.Printf("⚠️ Warning: No monitor set, cannot track payment %s", notification.PaymentID)
		return nil // Don't fail, just log warning
	}

	// Parse submitted_at time
	submittedAt, err := time.Parse(time.RFC3339, notification.SubmittedAt)
	if err != nil {
		log.Printf("Failed to parse submitted_at time: %v, using current time", err)
		submittedAt = time.Now()
	}

	// ✅ Use poem_id from Laravel notification  
	pendingPayment := &sui.PendingPayment{
		PaymentID:       notification.PaymentID,
		PoemID:          notification.PoemID, // ✅ Now available from Laravel
		TransactionHash: notification.TransactionHash,
		WalletAddress:   notification.WalletAddress,
		AmountRequired:  notification.AmountRequired,
		SubmittedAt:     submittedAt,
	}

	// Add to monitor for validation
	monitor.AddPendingPayment(pendingPayment)

	log.Printf("✅ Transaction %s added to monitor for payment %s", notification.TransactionHash, notification.PaymentID)
	return nil
}