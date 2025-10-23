package sui

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/coming-chat/go-sui/v2/types"
	"github.com/rabbitmq/amqp091-go"
)

type Monitor struct {
	client           *Client
	rabbitChannel    *amqp091.Channel
	pollingInterval  time.Duration
	lastEventCursor  *types.EventId
	stopChan         chan struct{}
	wg               sync.WaitGroup
	isRunning        bool
	mu               sync.RWMutex
	// Track pending payment transactions for validation
	pendingPayments  map[string]*PendingPayment
	paymentsMu       sync.RWMutex
	// Buffer for orphan events (events found before pending payment notification)
	orphanEvents     map[string]*PaymentCompleteEvent
	orphanEventsMu   sync.RWMutex
}

// PendingPayment represents a payment session awaiting blockchain confirmation
type PendingPayment struct {
	PaymentID       string    `json:"payment_id"`
	PoemID          uint64    `json:"poem_id"`
	TransactionHash string    `json:"transaction_hash"`
	WalletAddress   string    `json:"wallet_address"`
	AmountRequired  uint64    `json:"amount_required"`
	SubmittedAt     time.Time `json:"submitted_at"`
}

type MonitorConfig struct {
	Client           *Client
	RabbitChannel    *amqp091.Channel
	PollingInterval  time.Duration
}

type PaymentProcessedMessage struct {
	PaymentID      string `json:"payment_id"` // ✅ Added payment_id for Laravel tracking
	PoemID         uint64 `json:"poem_id"`
	UserAddress    string `json:"user_address"`
	AuthorAddress  string `json:"author_address"`
	SystemAddress  string `json:"system_address"`
	AmountPaid     uint64 `json:"amount_paid"`
	AuthorReceived uint64 `json:"author_received"`
	SystemReceived uint64 `json:"system_received"`
	TxDigest       string `json:"tx_digest"`
	ProcessedAt    int64  `json:"processed_at"`
}

func NewMonitor(config *MonitorConfig) (*Monitor, error) {
	if config.Client == nil {
		return nil, fmt.Errorf("Sui client is required")
	}
	if config.RabbitChannel == nil {
		return nil, fmt.Errorf("RabbitMQ channel is required")
	}

	pollingInterval := config.PollingInterval
	if pollingInterval == 0 {
		pollingInterval = 5 * time.Second // Default 5 second polling
	}

	return &Monitor{
		client:          config.Client,
		rabbitChannel:   config.RabbitChannel,
		pollingInterval: pollingInterval,
		stopChan:        make(chan struct{}),
		pendingPayments: make(map[string]*PendingPayment),
		orphanEvents:    make(map[string]*PaymentCompleteEvent),
	}, nil
}

func (m *Monitor) Start() {
	m.mu.Lock()
	if m.isRunning {
		m.mu.Unlock()
		return
	}
	m.isRunning = true
	m.mu.Unlock()

	log.Println("Starting Sui Payment Monitor...")

	m.wg.Add(1)
	go m.monitorEvents()

	log.Printf("Sui Payment Monitor started with %v polling interval", m.pollingInterval)
}

func (m *Monitor) Stop() {
	m.mu.Lock()
	if !m.isRunning {
		m.mu.Unlock()
		return
	}
	m.isRunning = false
	m.mu.Unlock()

	log.Println("Stopping Sui Payment Monitor...")
	close(m.stopChan)
	m.wg.Wait()
	log.Println("Sui Payment Monitor stopped")
}

func (m *Monitor) monitorEvents() {
	defer m.wg.Done()

	ticker := time.NewTicker(m.pollingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopChan:
			return
		case <-ticker.C:
			if err := m.pollEvents(); err != nil {
				log.Printf("Error polling Sui events: %v", err)
			}
		}
	}
}

func (m *Monitor) pollEvents() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Only log when we have pending payments to check
	m.paymentsMu.RLock()
	hasPendingPayments := len(m.pendingPayments) > 0
	if hasPendingPayments {
		log.Printf("🔍 Polling for PaymentComplete events (cursor: %v, %d pending)", m.lastEventCursor, len(m.pendingPayments))
	}

	// DEBUG: Check pending payment transactions directly
	for txDigest, payment := range m.pendingPayments {
		log.Printf("🔍 DEBUG: Checking transaction %s for payment %s", txDigest, payment.PaymentID)
		
		// Get transaction details
		txResponse, err := m.client.GetTransaction(ctx, txDigest)
		if err != nil {
			log.Printf("❌ Failed to get transaction %s: %v", txDigest, err)
			continue
		}
		
		log.Printf("✅ Transaction %s found", txDigest)
		log.Printf("  Status: %+v", txResponse.Effects)
		log.Printf("  Input: %+v", txResponse.Transaction)
		
		// Check if transaction was successful
		if txResponse.Effects != nil && txResponse.Effects.Data.V1 != nil {
			log.Printf("  Transaction executed successfully")
		} else {
			log.Printf("  ⚠️ Transaction may have failed")
		}
		
		// Check events in this transaction
		if txResponse.Events != nil && len(txResponse.Events) > 0 {
			log.Printf("📋 Transaction %s has %d events:", txDigest, len(txResponse.Events))
			for i, event := range txResponse.Events {
				log.Printf("  Event %d: Type=%s", i, event.Type)
				log.Printf("  Event %d: ParsedJson=%v", i, event.ParsedJson)
			}
		} else {
			log.Printf("⚠️ Transaction %s has no events", txDigest)
		}
	}
	m.paymentsMu.RUnlock()

	// Query for PaymentComplete events
	eventPage, err := m.client.GetEvents(ctx, "PaymentComplete", m.lastEventCursor, 50)
	if err != nil {
		if hasPendingPayments {
			log.Printf("❌ Failed to query events: %v", err)
		}
		return fmt.Errorf("failed to query events: %w", err)
	}

	if len(eventPage.Data) == 0 {
		// Only log if we have pending payments
		if hasPendingPayments {
			log.Printf("⚪ No new PaymentComplete events found")
		}
		return nil // No new events
	}

	log.Printf("Found %d new PaymentComplete events", len(eventPage.Data))

	processedCount := 0
	skippedCount := 0

	// Process events in chronological order with fast skipping of old events
	for _, event := range eventPage.Data {
		// Always update cursor to move forward, regardless of processing
		m.lastEventCursor = &event.Id

		// ✅ Fast skip old events at cursor level (before expensive processing)
		if event.TimestampMs != nil {
			eventTimeMs := event.TimestampMs.Int64()
			eventTime := time.Unix(eventTimeMs/1000, 0)
			if time.Since(eventTime) > 10*time.Minute {
				skippedCount++
				continue // Skip old events but keep cursor moving
			}
		}

		// Process only fresh events
		if err := m.processEventFresh(&event); err != nil {
			log.Printf("Error processing event %s: %v", event.Id.TxDigest.String(), err)
			continue
		}
		processedCount++
	}

	// Log efficiency metrics
	if len(eventPage.Data) > 0 {
		lastEvent := eventPage.Data[len(eventPage.Data)-1]
		if skippedCount > 0 {
			log.Printf("📍 Fast-skipped %d old events, processed %d fresh events. Cursor: %s", 
				skippedCount, processedCount, lastEvent.Id.TxDigest.String())
		} else if processedCount > 0 {
			log.Printf("📍 Processed %d fresh events. Cursor: %s", 
				processedCount, lastEvent.Id.TxDigest.String())
		}
	}

	return nil
}

func (m *Monitor) processEvent(event *types.SuiEvent) error {
	// Parse the PaymentComplete event
	paymentEvent, err := m.client.ParsePaymentCompleteEvent(event)
	if err != nil {
		return fmt.Errorf("failed to parse payment event: %w", err)
	}

	// ✅ Filter out events older than 10 minutes
	if event.TimestampMs != nil {
		eventTimeMs := event.TimestampMs.Int64()
		eventTime := time.Unix(eventTimeMs/1000, 0)
		if time.Since(eventTime) > 10*time.Minute {
			return nil // Skip old events silently
		}
	}

	log.Printf("Processing payment event for poem %d: %d micro-USDC (tx: %s)", 
		paymentEvent.PoemID, paymentEvent.AmountPaid, paymentEvent.TxDigest)

	// ✅ CRITICAL: Validate this event against pending payments
	pendingPayment, err := m.validatePaymentEvent(paymentEvent)
	return m.handleValidatedPayment(pendingPayment, paymentEvent, err)
}

// processEventFresh processes fresh events without time filtering (already filtered)
func (m *Monitor) processEventFresh(event *types.SuiEvent) error {
	// Parse the PaymentComplete event
	paymentEvent, err := m.client.ParsePaymentCompleteEvent(event)
	if err != nil {
		return fmt.Errorf("failed to parse payment event: %w", err)
	}

	log.Printf("Processing payment event for poem %d: %d micro-USDC (tx: %s)", 
		paymentEvent.PoemID, paymentEvent.AmountPaid, paymentEvent.TxDigest)

	// ✅ CRITICAL: Validate this event against pending payments
	pendingPayment, err := m.validatePaymentEvent(paymentEvent)

	return m.handleValidatedPayment(pendingPayment, paymentEvent, err)
}

// handleValidatedPayment handles common logic for processing validated payment events
func (m *Monitor) handleValidatedPayment(pendingPayment *PendingPayment, paymentEvent *PaymentCompleteEvent, validationErr error) error {
	if validationErr != nil {
		// If no pending payment found, store as orphan event for later processing
		if validationErr.Error() == fmt.Sprintf("no pending payment found for transaction %s", paymentEvent.TxDigest) {
			log.Printf("💤 Storing orphan event for tx %s (payment may arrive later)", paymentEvent.TxDigest)
			m.orphanEventsMu.Lock()
			m.orphanEvents[paymentEvent.TxDigest] = paymentEvent
			m.orphanEventsMu.Unlock()
			return nil // Don't treat as error, just defer processing
		}
		log.Printf("Payment validation failed for tx %s: %v", paymentEvent.TxDigest, validationErr)
		return validationErr
	}

	// ✅ Verify amounts and distribution
	if err := m.validatePaymentAmounts(paymentEvent, pendingPayment); err != nil {
		log.Printf("Amount validation failed for tx %s: %v", paymentEvent.TxDigest, err)
		return err
	}

	// ✅ Check for duplicate processing
	if err := m.checkDuplicateTransaction(paymentEvent.TxDigest); err != nil {
		log.Printf("Duplicate transaction detected: %s", paymentEvent.TxDigest)
		return err
	}

	// Create message for Laravel with payment_id
	message := PaymentProcessedMessage{
		PoemID:         paymentEvent.PoemID,
		UserAddress:    paymentEvent.UserAddress,
		AuthorAddress:  paymentEvent.AuthorAddress,
		SystemAddress:  paymentEvent.SystemAddress,
		AmountPaid:     paymentEvent.AmountPaid,
		AuthorReceived: paymentEvent.AuthorReceived,
		SystemReceived: paymentEvent.SystemReceived,
		TxDigest:       paymentEvent.TxDigest,
		ProcessedAt:    time.Now().Unix(),
	}

	// Add the payment_id for Laravel to update the correct record
	message.PaymentID = pendingPayment.PaymentID

	// Send to RabbitMQ
	if err := m.publishPaymentProcessed(&message); err != nil {
		return fmt.Errorf("failed to publish payment processed message: %w", err)
	}

	// ✅ Remove from pending payments after successful processing
	m.removePendingPayment(paymentEvent.TxDigest)

	log.Printf("✅ Payment validated and processed: poem %d, payment_id %s (amount: %d, author: %d, system: %d)", 
		paymentEvent.PoemID, pendingPayment.PaymentID, paymentEvent.AmountPaid, paymentEvent.AuthorReceived, paymentEvent.SystemReceived)
	
	return nil
}

func (m *Monitor) processOrphanEvent(paymentEvent *PaymentCompleteEvent) error {
	log.Printf("🔄 Processing orphan event for poem %d: %d micro-USDC (tx: %s)", 
		paymentEvent.PoemID, paymentEvent.AmountPaid, paymentEvent.TxDigest)

	// ✅ CRITICAL: Validate this event against pending payments (should now exist)
	pendingPayment, err := m.validatePaymentEvent(paymentEvent)
	if err != nil {
		log.Printf("Orphan event validation failed for tx %s: %v", paymentEvent.TxDigest, err)
		return err
	}

	// ✅ Verify amounts and distribution
	if err := m.validatePaymentAmounts(paymentEvent, pendingPayment); err != nil {
		log.Printf("Orphan event amount validation failed for tx %s: %v", paymentEvent.TxDigest, err)
		return err
	}

	// ✅ Check for duplicate processing
	if err := m.checkDuplicateTransaction(paymentEvent.TxDigest); err != nil {
		log.Printf("Orphan event duplicate transaction detected: %s", paymentEvent.TxDigest)
		return err
	}

	// Create message for Laravel with payment_id
	message := PaymentProcessedMessage{
		PoemID:         paymentEvent.PoemID,
		UserAddress:    paymentEvent.UserAddress,
		AuthorAddress:  paymentEvent.AuthorAddress,
		SystemAddress:  paymentEvent.SystemAddress,
		AmountPaid:     paymentEvent.AmountPaid,
		AuthorReceived: paymentEvent.AuthorReceived,
		SystemReceived: paymentEvent.SystemReceived,
		TxDigest:       paymentEvent.TxDigest,
		ProcessedAt:    time.Now().Unix(),
	}

	// Add the payment_id for Laravel to update the correct record
	message.PaymentID = pendingPayment.PaymentID

	// Send to RabbitMQ
	if err := m.publishPaymentProcessed(&message); err != nil {
		return fmt.Errorf("failed to publish orphan payment processed message: %w", err)
	}

	// ✅ Remove from pending payments after successful processing
	m.removePendingPayment(paymentEvent.TxDigest)

	log.Printf("✅ Orphan payment validated and processed: poem %d, payment_id %s (amount: %d, author: %d, system: %d)", 
		paymentEvent.PoemID, pendingPayment.PaymentID, paymentEvent.AmountPaid, paymentEvent.AuthorReceived, paymentEvent.SystemReceived)

	return nil
}

func (m *Monitor) publishPaymentProcessed(message *PaymentProcessedMessage) error {
	body, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}

	err = m.rabbitChannel.Publish(
		"",                    // exchange
		"payment.completed",   // routing key
		false,                 // mandatory
		false,                 // immediate
		amqp091.Publishing{
			ContentType: "application/json",
			Body:        body,
			Headers: amqp091.Table{
				"type":        "payment_completed",
				"poem_id":     int64(message.PoemID),     // Convert to int64
				"tx_digest":   message.TxDigest,
				"amount_paid": int64(message.AmountPaid), // Convert to int64
			},
		})

	if err != nil {
		return fmt.Errorf("failed to publish to RabbitMQ: %w", err)
	}

	return nil
}

func (m *Monitor) IsRunning() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.isRunning
}