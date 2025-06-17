package rabbitmq

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/poet-crypto/cryptocontroller/internal/config"
	"github.com/rabbitmq/amqp091-go"
)

type SuiConsumer struct {
	config    config.RabbitMQConfig
	suiConfig config.SuiConfig
	conn      *amqp091.Connection
	channel   *amqp091.Channel
	stopChan  chan struct{}
	wg        sync.WaitGroup
	isRunning bool
	mu        sync.RWMutex
	// Monitor for payment validation - set after creation
	monitor   SuiMonitor
	monitorMu sync.RWMutex
}

// SuiMonitor interface to avoid circular imports
type SuiMonitor interface {
	AddPendingPayment(payment interface{})
}

// Old Ethereum structs removed - Sui doesn't need payment generation

type ConfigRequest struct {
	RequestID string `json:"request_id"`
}

type ConfigResponse struct {
	RequestID     string `json:"request_id"`
	Success       bool   `json:"success"`
	PackageID     string `json:"package_id"`
	ModuleName    string `json:"module_name"`
	FunctionName  string `json:"function_name"`
	SystemAddress string `json:"system_address"`
	Network       string `json:"network"`
	RPCURL        string `json:"rpc_url"`
}

type TransactionNotification struct {
	PaymentID       string `json:"payment_id"`
	PoemID          uint64 `json:"poem_id"`
	TransactionHash string `json:"transaction_hash"`
	WalletAddress   string `json:"wallet_address"`
	AmountRequired  uint64 `json:"amount_required"`
	SubmittedAt     string `json:"submitted_at"`
}

func NewSuiConsumer(rabbitConfig config.RabbitMQConfig, suiConfig config.SuiConfig) (*SuiConsumer, error) {
	return &SuiConsumer{
		config:    rabbitConfig,
		suiConfig: suiConfig,
		stopChan:  make(chan struct{}),
	}, nil
}

func (c *SuiConsumer) Start() {
	c.mu.Lock()
	if c.isRunning {
		c.mu.Unlock()
		return
	}
	c.isRunning = true
	c.mu.Unlock()

	log.Println("Starting Sui RabbitMQ Consumer...")

	c.wg.Add(1)
	go c.connect()
}

func (c *SuiConsumer) Stop() {
	c.mu.Lock()
	if !c.isRunning {
		c.mu.Unlock()
		return
	}
	c.isRunning = false
	c.mu.Unlock()

	log.Println("Stopping Sui RabbitMQ Consumer...")
	close(c.stopChan)
	c.wg.Wait()

	if c.channel != nil {
		c.channel.Close()
	}
	if c.conn != nil {
		c.conn.Close()
	}
	log.Println("Sui RabbitMQ Consumer stopped")
}

func (c *SuiConsumer) connect() {
	defer c.wg.Done()

	for {
		select {
		case <-c.stopChan:
			return
		default:
		}

		connStr := fmt.Sprintf("amqp://%s:%s@%s:%d/%s",
			c.config.Username, c.config.Password, c.config.Host, c.config.Port, c.config.VHost)

		conn, err := amqp091.Dial(connStr)
		if err != nil {
			log.Printf("Failed to connect to RabbitMQ: %v. Retrying in 5 seconds...", err)
			time.Sleep(5 * time.Second)
			continue
		}

		c.conn = conn
		log.Printf("Connected to RabbitMQ at %s:%d", c.config.Host, c.config.Port)

		channel, err := conn.Channel()
		if err != nil {
			log.Printf("Failed to open channel: %v. Retrying in 5 seconds...", err)
			conn.Close()
			time.Sleep(5 * time.Second)
			continue
		}

		c.channel = channel

		// Declare queues
		if err := c.declareQueues(); err != nil {
			log.Printf("Failed to declare queues: %v. Retrying in 5 seconds...", err)
			channel.Close()
			conn.Close()
			time.Sleep(5 * time.Second)
			continue
		}

		// Start consuming
		if err := c.startConsuming(); err != nil {
			log.Printf("Failed to start consuming: %v. Retrying in 5 seconds...", err)
			channel.Close()
			conn.Close()
			time.Sleep(5 * time.Second)
			continue
		}

		// Wait for connection to close or stop signal
		closeChan := make(chan *amqp091.Error)
		conn.NotifyClose(closeChan)

		select {
		case <-c.stopChan:
			return
		case closeErr := <-closeChan:
			log.Printf("RabbitMQ connection closed: %v. Reconnecting...", closeErr)
			c.channel = nil
			c.conn = nil
			time.Sleep(5 * time.Second)
		}
	}
}

func (c *SuiConsumer) declareQueues() error {
	queues := []string{
		"payment.completed", 
		"payment.expired",
		"payment.transaction",
		"config.request",
		"config.response",
	}

	for _, queue := range queues {
		_, err := c.channel.QueueDeclare(
			queue, // name
			true,  // durable
			false, // delete when unused
			false, // exclusive
			false, // no-wait
			nil,   // arguments
		)
		if err != nil {
			return fmt.Errorf("failed to declare queue %s: %w", queue, err)
		}
	}

	return nil
}

func (c *SuiConsumer) startConsuming() error {
	// Generate unique consumer tags
	configConsumerTag := fmt.Sprintf("sui-controller-config-%d", rand.Int31())
	transactionConsumerTag := fmt.Sprintf("sui-controller-transaction-%d", rand.Int31())

	// Consume config requests
	configMsgs, err := c.channel.Consume(
		"config.request",   // queue
		configConsumerTag,  // consumer
		false,              // auto-ack
		false,              // exclusive
		false,              // no-local
		false,              // no-wait
		nil,                // args
	)
	if err != nil {
		return fmt.Errorf("failed to register config consumer: %w", err)
	}

	// Consume transaction notifications
	transactionMsgs, err := c.channel.Consume(
		"payment.transaction",    // queue
		transactionConsumerTag,   // consumer
		false,                    // auto-ack
		false,                    // exclusive
		false,                    // no-local
		false,                    // no-wait
		nil,                      // args
	)
	if err != nil {
		return fmt.Errorf("failed to register transaction consumer: %w", err)
	}

	// Handle config requests
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case <-c.stopChan:
				return
			case msg, ok := <-configMsgs:
				if !ok {
					return
				}
				c.handleConfigRequest(msg)
			}
		}
	}()

	// Handle transaction notifications
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case <-c.stopChan:
				return
			case msg, ok := <-transactionMsgs:
				if !ok {
					return
				}
				c.handleTransactionNotification(msg)
			}
		}
	}()

	log.Println("Started consuming config requests and transaction notifications")
	return nil
}


func (c *SuiConsumer) handleConfigRequest(msg amqp091.Delivery) {
	defer func() {
		if err := msg.Ack(false); err != nil {
			log.Printf("Failed to ack config message: %v", err)
		}
	}()

	var request ConfigRequest
	if err := json.Unmarshal(msg.Body, &request); err != nil {
		log.Printf("Failed to unmarshal config request: %v", err)
		return
	}

	log.Printf("Processing config request: %s", request.RequestID)

	response := ConfigResponse{
		RequestID:     request.RequestID,
		Success:       true,
		PackageID:     c.suiConfig.PackageID,
		ModuleName:    c.suiConfig.ModuleName,
		FunctionName:  c.suiConfig.FunctionName,
		SystemAddress: c.suiConfig.SystemAddress,
		Network:       c.suiConfig.Network,
		RPCURL:        c.suiConfig.RPCURL,
	}

	// Send response back to Laravel
	if err := c.publishConfigResponse(&response); err != nil {
		log.Printf("Failed to publish config response: %v", err)
		return
	}

	log.Printf("Config request completed: %s", request.RequestID)
}

func (c *SuiConsumer) handleTransactionNotification(msg amqp091.Delivery) {
	defer func() {
		if err := msg.Ack(false); err != nil {
			log.Printf("Failed to ack transaction message: %v", err)
		}
	}()

	var notification TransactionNotification
	if err := json.Unmarshal(msg.Body, &notification); err != nil {
		log.Printf("Failed to unmarshal transaction notification: %v", err)
		return
	}

	log.Printf("Processing transaction notification: %s (tx: %s)", notification.PaymentID, notification.TransactionHash)

	// ✅ CRITICAL: Use new validation logic
	if err := c.handleTransactionNotificationWithValidation(notification); err != nil {
		log.Printf("Failed to process transaction notification: %v", err)
	}
}

// Old Ethereum methods removed - Sui doesn't need payment generation or responses

func (c *SuiConsumer) publishConfigResponse(response *ConfigResponse) error {
	body, err := json.Marshal(response)
	if err != nil {
		return fmt.Errorf("failed to marshal config response: %w", err)
	}

	return c.channel.Publish(
		"",               // exchange
		"config.response", // routing key
		false,            // mandatory
		false,            // immediate
		amqp091.Publishing{
			ContentType: "application/json",
			Body:        body,
			Headers: amqp091.Table{
				"type":       "config_response",
				"request_id": response.RequestID,
			},
		})
}

func (c *SuiConsumer) GetChannel() *amqp091.Channel {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.channel
}

func (c *SuiConsumer) IsRunning() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.isRunning
}