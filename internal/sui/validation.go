package sui

import (
	"fmt"
	"log"
	"sync"
)

// AddPendingPayment tracks a submitted payment transaction for validation
func (m *Monitor) AddPendingPayment(paymentInterface interface{}) {
	payment, ok := paymentInterface.(*PendingPayment)
	if !ok {
		log.Printf("Invalid payment type passed to AddPendingPayment")
		return
	}
	
	m.paymentsMu.Lock()
	m.pendingPayments[payment.TransactionHash] = payment
	m.paymentsMu.Unlock()
	
	log.Printf("Added pending payment: %s (tx: %s)", payment.PaymentID, payment.TransactionHash)
	
	// Check if we have an orphan event for this transaction
	m.orphanEventsMu.Lock()
	if orphanEvent, exists := m.orphanEvents[payment.TransactionHash]; exists {
		log.Printf("🎯 Found matching orphan event for tx %s, processing now!", payment.TransactionHash)
		delete(m.orphanEvents, payment.TransactionHash)
		m.orphanEventsMu.Unlock()
		
		// Process the orphan event now that we have the pending payment
		go func() {
			if err := m.processOrphanEvent(orphanEvent); err != nil {
				log.Printf("Error processing orphan event %s: %v", payment.TransactionHash, err)
			}
		}()
	} else {
		m.orphanEventsMu.Unlock()
	}
}

// validatePaymentEvent validates a PaymentComplete event against pending payments
func (m *Monitor) validatePaymentEvent(event *PaymentCompleteEvent) (*PendingPayment, error) {
	m.paymentsMu.RLock()
	defer m.paymentsMu.RUnlock()

	// Find the pending payment by transaction hash
	pendingPayment, exists := m.pendingPayments[event.TxDigest]
	if !exists {
		return nil, fmt.Errorf("no pending payment found for transaction %s", event.TxDigest)
	}

	// Validate poem_id matches
	if pendingPayment.PoemID != event.PoemID {
		return nil, fmt.Errorf("poem_id mismatch: expected %d, got %d", pendingPayment.PoemID, event.PoemID)
	}

	return pendingPayment, nil
}

// validatePaymentAmounts verifies the 70/30 distribution is correct
func (m *Monitor) validatePaymentAmounts(event *PaymentCompleteEvent, pending *PendingPayment) error {
	// Check minimum payment amount
	if event.AmountPaid < pending.AmountRequired {
		return fmt.Errorf("insufficient payment: required %d, paid %d", pending.AmountRequired, event.AmountPaid)
	}

	// Calculate expected distribution (70% author, 30% system)
	expectedAuthor := (event.AmountPaid * 70) / 100
	expectedSystem := event.AmountPaid - expectedAuthor

	// Validate distribution matches smart contract logic
	if event.AuthorReceived != expectedAuthor {
		return fmt.Errorf("author amount mismatch: expected %d, received %d", expectedAuthor, event.AuthorReceived)
	}

	if event.SystemReceived != expectedSystem {
		return fmt.Errorf("system amount mismatch: expected %d, received %d", expectedSystem, event.SystemReceived)
	}

	// Verify total distribution equals payment amount
	if event.AuthorReceived+event.SystemReceived != event.AmountPaid {
		return fmt.Errorf("distribution total mismatch: author(%d) + system(%d) != paid(%d)",
			event.AuthorReceived, event.SystemReceived, event.AmountPaid)
	}

	return nil
}

// processedTransactions tracks processed tx digests to prevent duplicates
var processedTransactions = make(map[string]bool)
var processedTxMu sync.RWMutex

// checkDuplicateTransaction prevents duplicate event processing
func (m *Monitor) checkDuplicateTransaction(txDigest string) error {
	processedTxMu.Lock()
	defer processedTxMu.Unlock()

	if processedTransactions[txDigest] {
		return fmt.Errorf("transaction %s already processed", txDigest)
	}

	processedTransactions[txDigest] = true
	return nil
}

// removePendingPayment removes a payment from pending tracking after successful processing
func (m *Monitor) removePendingPayment(txDigest string) {
	m.paymentsMu.Lock()
	defer m.paymentsMu.Unlock()
	delete(m.pendingPayments, txDigest)
	log.Printf("Removed pending payment for tx: %s", txDigest)
}

// GetPendingPaymentsCount returns the number of pending payments being tracked
func (m *Monitor) GetPendingPaymentsCount() int {
	m.paymentsMu.RLock()
	defer m.paymentsMu.RUnlock()
	return len(m.pendingPayments)
}