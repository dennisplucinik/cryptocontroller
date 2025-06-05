package rabbitmq

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/poet-crypto/cryptocontroller/internal/config"
	"github.com/poet-crypto/cryptocontroller/internal/ethereum"
	"github.com/poet-crypto/cryptocontroller/internal/gas"
	"github.com/poet-crypto/cryptocontroller/internal/wallet"
	"github.com/poet-crypto/cryptocontroller/pkg/models"
	"github.com/rabbitmq/amqp091-go"
)

type Consumer struct {
	cfg             config.RabbitMQConfig
	ethConfig       config.EthereumConfig
	conn            *amqp091.Connection
	channel         *amqp091.Channel
	walletManager   *wallet.Manager
	ethClient       *ethereum.Client
	gasFetcher      *gas.GasPriceFetcher
	usdcMonitor     USDCMonitorInterface
	usdcDistributor USDCDistributorInterface
	stopCh          chan bool
}

// USDCMonitorInterface для dependency injection
type USDCMonitorInterface interface {
	AddPaymentWatch(paymentID string, address common.Address, expectedAmount float64, poemPrice float64, expiresAt time.Time, authorAddress, systemAddress string)
	RemovePaymentWatch(paymentID string, address common.Address)
	UpdateRabbitChannel(channel *amqp091.Channel)
}

// USDCDistributorInterface для dependency injection
type USDCDistributorInterface interface {
	UpdateRabbitChannel(channel *amqp091.Channel)
}

type CoinGeckoPriceResponse struct {
	Ethereum struct {
		USD float64 `json:"usd"`
	} `json:"ethereum"`
}

func NewConsumer(cfg config.RabbitMQConfig, ethConfig config.EthereumConfig, walletManager *wallet.Manager, ethClient *ethereum.Client) (*Consumer, error) {
	return &Consumer{
		cfg:           cfg,
		ethConfig:     ethConfig,
		walletManager: walletManager,
		ethClient:     ethClient,
		gasFetcher:    gas.NewGasPriceFetcher(ethConfig.Network),
		stopCh:        make(chan bool),
	}, nil
}

func (c *Consumer) SetUSDCMonitor(monitor USDCMonitorInterface) {
	c.usdcMonitor = monitor
}

func (c *Consumer) SetUSDCDistributor(distributor USDCDistributorInterface) {
	c.usdcDistributor = distributor
}

// updateChannelsInComponents updates RabbitMQ channels in all connected components
func (c *Consumer) updateChannelsInComponents() {
	if c.usdcMonitor != nil {
		c.usdcMonitor.UpdateRabbitChannel(c.channel)
		log.Println("Updated RabbitMQ channel in USDCMonitor")
	}
	if c.usdcDistributor != nil {
		c.usdcDistributor.UpdateRabbitChannel(c.channel)
		log.Println("Updated RabbitMQ channel in USDCDistributor")
	}
}

func (c *Consumer) Start() error {
	log.Println("Starting RabbitMQ consumer...")

	for {
		select {
		case <-c.stopCh:
			log.Println("Consumer stop signal received")
			return nil
		default:
		}

		if err := c.connect(); err != nil {
			log.Printf("Failed to connect to RabbitMQ: %v. Retrying in 5 seconds...", err)
			select {
			case <-time.After(5 * time.Second):
				continue
			case <-c.stopCh:
				log.Println("Consumer stop signal received during reconnect")
				return nil
			}
		}

		// Update channels in all components after successful connection
		c.updateChannelsInComponents()

		// Start consuming payments and cancellations in parallel
		paymentErr := make(chan error, 1)
		go func() {
			paymentErr <- c.consume()
		}()
		
		cancelErr := make(chan error, 1)
		go func() {
			cancelErr <- c.consumeCancellations()
		}()
		
		// Wait for either consumer to fail
		select {
		case err := <-paymentErr:
			log.Printf("Payment consumer error: %v. Reconnecting in 5 seconds...", err)
		case err := <-cancelErr:
			log.Printf("Cancellation consumer error: %v. Reconnecting in 5 seconds...", err)
		case <-c.stopCh:
			log.Println("Consumer stop signal received")
			return nil
		}
		
		c.disconnect()
		select {
		case <-time.After(5 * time.Second):
			continue
		case <-c.stopCh:
			log.Println("Consumer stop signal received after error")
			return nil
		}
	}
}

func (c *Consumer) connect() error {
	// Connect to RabbitMQ
	connStr := fmt.Sprintf("amqp://%s:%s@%s:%d/%s",
		c.cfg.Username,
		c.cfg.Password,
		c.cfg.Host,
		c.cfg.Port,
		c.cfg.VHost,
	)

	var err error
	c.conn, err = amqp091.Dial(connStr)
	if err != nil {
		return fmt.Errorf("failed to connect to RabbitMQ: %w", err)
	}

	c.channel, err = c.conn.Channel()
	if err != nil {
		return fmt.Errorf("failed to open channel: %w", err)
	}

	// Setup connection loss notification
	c.conn.NotifyClose(make(chan *amqp091.Error))

	log.Printf("Connected to RabbitMQ on %s:%d, vhost: %s", c.cfg.Host, c.cfg.Port, c.cfg.VHost)
	return nil
}

func (c *Consumer) consume() error {
	// Declare the queue (should already exist, but ensure)
	_, err := c.channel.QueueDeclare(
		"payment.calculate", // queue name
		true,                // durable
		false,               // auto-delete
		false,               // exclusive
		false,               // no-wait
		nil,                 // arguments
	)
	if err != nil {
		return fmt.Errorf("failed to declare queue: %w", err)
	}

	// Set QoS to handle one message at a time
	err = c.channel.Qos(1, 0, false)
	if err != nil {
		return fmt.Errorf("failed to set QoS: %w", err)
	}

	// Start consuming messages
	msgs, err := c.channel.Consume(
		"payment.calculate", // queue
		"crypto-controller", // consumer tag
		false,               // auto-ack (we'll ack manually)
		false,               // exclusive
		false,               // no-local
		false,               // no-wait
		nil,                 // args
	)
	if err != nil {
		return fmt.Errorf("failed to consume messages: %w", err)
	}

	log.Println("Waiting for payment calculation requests...")

	// Process messages
	for {
		select {
		case msg, ok := <-msgs:
			if !ok {
				return fmt.Errorf("message channel closed")
			}
			if msg.Body != nil {
				c.handleCalculationRequest(msg)
			}
		case <-c.stopCh:
			log.Println("Stopping RabbitMQ consumer...")
			return nil
		case <-c.conn.NotifyClose(make(chan *amqp091.Error)):
			return fmt.Errorf("connection closed")
		}
	}
}

func (c *Consumer) handleCalculationRequest(msg amqp091.Delivery) {
	log.Printf("Received calculation request, correlation ID: %s", msg.CorrelationId)

	// Parse request
	var request models.PaymentCalculationRequest
	if err := json.Unmarshal(msg.Body, &request); err != nil {
		log.Printf("Failed to parse request: %v", err)
		msg.Nack(false, false) // Don't requeue malformed messages
		return
	}

	log.Printf("Processing payment calculation request for payment_id: %s", request.PaymentID)

	// Generate payment address
	paymentWallet, err := c.walletManager.GeneratePaymentAddress()
	if err != nil {
		log.Printf("Failed to generate payment address: %v", err)
		msg.Nack(false, true) // Requeue for retry
		return
	}

	// Calculate payment breakdown using dynamic poem price (gas price fetched inside)
	breakdown := c.calculatePaymentBreakdown(request.PoemPrice)

	// Create response
	expiresAt := time.Now().Add(60 * time.Minute) // 60 minute expiry
	response := models.PaymentCalculationResponse{
		WalletAddress: paymentWallet.Address.Hex(),
		TotalAmount:   breakdown.TotalAmount,
		Breakdown:     breakdown,
		ExpiresAt:     expiresAt,
	}

	// Add payment to monitoring (if monitor is available)
	if c.usdcMonitor != nil {
		// Use payment ID from Laravel
		paymentID := request.PaymentID
		
		// Get wallet addresses - author from request, system from configuration
		authorAddress := request.AuthorAddress           // Author address from Laravel request
		systemAddress := c.ethConfig.SystemWalletAddress // Configurable system address
		
		c.usdcMonitor.AddPaymentWatch(
			paymentID,
			paymentWallet.Address,
			breakdown.TotalAmount,
			request.PoemPrice,
			expiresAt,
			authorAddress,
			systemAddress,
		)
		
		log.Printf("Added payment %s to monitoring", paymentID)
	}

	// Send response
	if err := c.sendResponse(msg, response); err != nil {
		log.Printf("Failed to send response: %v", err)
		msg.Nack(false, true) // Requeue for retry
		return
	}

	log.Printf("Payment calculation completed: %s -> %.6f USDC", 
		paymentWallet.Address.Hex(), breakdown.TotalAmount)

	// Acknowledge message
	msg.Ack(false)
}

func (c *Consumer) calculatePaymentBreakdown(poemPrice float64) models.PaymentBreakdown {
	// Use the SAME gas calculation logic as ETH funding in distributor
	const usdcTransferGas = 65000 // Gas limit for USDC transfer
	const totalGasNeeded = usdcTransferGas * 2 // 2 transfers (author + system)

	// Get smart gas price using the SAME API as distributor
	gasPrice, err := c.gasFetcher.GetRecommendedGasPrice("fast")
	if err != nil {
		log.Printf("Failed to get smart gas price, using fallback: %v", err)
		// Fallback to conservative gas price (same as distributor)
		gasPrice = big.NewInt(30000000000) // 30 Gwei
	}
	
	actualGasPrice := gasPrice.Uint64()
	log.Printf("  Using smart gas price: %d wei (%.2f Gwei)", actualGasPrice, float64(actualGasPrice)/1e9)

	// Apply 30% buffer for gas price volatility (higher than distributor to cover time gaps)
	bufferedGasPrice := new(big.Int).Mul(gasPrice, big.NewInt(130))
	bufferedGasPrice = bufferedGasPrice.Div(bufferedGasPrice, big.NewInt(100))
	
	// Calculate total gas fee in ETH with buffer (same as distributor logic)
	gasFeeWei := float64(bufferedGasPrice.Uint64() * totalGasNeeded)
	gasFeeEth := gasFeeWei / 1e18

	// Get current ETH price from CoinGecko API
	ethToUsdcRate := c.getETHPrice()
	if ethToUsdcRate == 0 {
		// Fallback to conservative estimate if API fails
		ethToUsdcRate = 3500.0
		log.Printf("  Using fallback ETH price: %.2f", ethToUsdcRate)
	} else {
		log.Printf("  Current ETH price: %.2f USD", ethToUsdcRate)
	}
	
	// Calculate total gas fee in USDC with buffer
	bufferedGasFee := gasFeeEth * ethToUsdcRate

	// Calculate payment distribution using config parameters
	// Author transaction: configurable % of poem price
	authorAmount := poemPrice * c.ethConfig.AuthorShare
	
	// System transaction: configurable % of poem price + gas compensation
	systemAmount := poemPrice * c.ethConfig.SystemShare
	
	// Total network fees for BOTH transactions (already calculated above)
	totalNetworkFees := bufferedGasFee  // This already includes gas for both author + system transfers

	// Log detailed calculation for debugging
	log.Printf("Gas calculation details:")
	log.Printf("  Poem price: %.6f USDC", poemPrice)
	log.Printf("  Author share (%.1f%%): %.6f USDC", c.ethConfig.AuthorShare*100, authorAmount)
	log.Printf("  System share (%.1f%%): %.6f USDC", c.ethConfig.SystemShare*100, systemAmount)
	log.Printf("  Gas price: %d wei (%.2f Gwei)", actualGasPrice, float64(actualGasPrice)/1e9)
	log.Printf("  Gas limit: %d", totalGasNeeded)
	log.Printf("  Gas fee (wei): %.0f", gasFeeWei)
	log.Printf("  Gas fee (ETH): %.8f", gasFeeEth)
	log.Printf("  ETH/USDC rate: %.2f", ethToUsdcRate)
	log.Printf("  Gas price buffer: 30.0%%")
	log.Printf("  Total network fees: %.6f", totalNetworkFees)

	return models.PaymentBreakdown{
		BasePrice:     poemPrice,
		NetworkFees:   totalNetworkFees,
		TotalAmount:   poemPrice + totalNetworkFees,
	}
}

func (c *Consumer) sendResponse(msg amqp091.Delivery, response models.PaymentCalculationResponse) error {
	// Check if channel is available
	if c.channel == nil || c.channel.IsClosed() {
		return fmt.Errorf("RabbitMQ channel is closed")
	}

	responseBody, err := json.Marshal(response)
	if err != nil {
		return fmt.Errorf("failed to marshal response: %w", err)
	}

	return c.channel.Publish(
		"",           // exchange
		msg.ReplyTo,  // routing key (reply queue)
		false,        // mandatory
		false,        // immediate
		amqp091.Publishing{
			CorrelationId: msg.CorrelationId,
			ContentType:   "application/json",
			Body:          responseBody,
		},
	)
}

func (c *Consumer) disconnect() {
	if c.channel != nil {
		c.channel.Close()
		c.channel = nil
	}
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
}

func (c *Consumer) Stop() {
	if c.stopCh != nil {
		close(c.stopCh)
	}
	c.disconnect()
}

func (c *Consumer) GetChannel() *amqp091.Channel {
	return c.channel
}

// consumeCancellations handles payment cancellation messages
func (c *Consumer) consumeCancellations() error {
	// Declare the cancellation queue
	_, err := c.channel.QueueDeclare(
		"payment.cancel", // queue name
		true,             // durable
		false,            // auto-delete
		false,            // exclusive
		false,            // no-wait
		nil,              // arguments
	)
	if err != nil {
		return fmt.Errorf("failed to declare cancellation queue: %w", err)
	}

	// Start consuming cancellation messages
	msgs, err := c.channel.Consume(
		"payment.cancel",          // queue
		"crypto-controller-cancel", // consumer tag
		false,                     // auto-ack (we'll ack manually)
		false,                     // exclusive
		false,                     // no-local
		false,                     // no-wait
		nil,                       // args
	)
	if err != nil {
		return fmt.Errorf("failed to consume cancellation messages: %w", err)
	}

	log.Println("Waiting for payment cancellation requests...")

	// Process cancellation messages
	for {
		select {
		case msg, ok := <-msgs:
			if !ok {
				return fmt.Errorf("cancellation message channel closed")
			}
			if msg.Body != nil {
				c.handleCancellationRequest(msg)
			}
		case <-c.stopCh:
			log.Println("Stopping cancellation consumer...")
			return nil
		}
	}
}

// handleCancellationRequest processes a payment cancellation request
func (c *Consumer) handleCancellationRequest(msg amqp091.Delivery) {
	log.Printf("Received cancellation request")

	// Parse request
	var cancellation models.PaymentCancellation
	if err := json.Unmarshal(msg.Body, &cancellation); err != nil {
		log.Printf("Failed to parse cancellation request: %v", err)
		msg.Nack(false, false) // Don't requeue malformed messages
		return
	}

	log.Printf("Processing cancellation for payment_id: %s, address: %s", cancellation.PaymentID, cancellation.WalletAddress)

	// Remove from monitoring
	if c.usdcMonitor != nil {
		address := common.HexToAddress(cancellation.WalletAddress)
		c.usdcMonitor.RemovePaymentWatch(cancellation.PaymentID, address)
	}

	// Acknowledge message
	msg.Ack(false)
	log.Printf("Payment cancellation processed: %s", cancellation.PaymentID)
}

// getETHPrice fetches current ETH price from CoinGecko API
func (c *Consumer) getETHPrice() float64 {
	// Use CoinGecko free API
	url := "https://api.coingecko.com/api/v3/simple/price?ids=ethereum&vs_currencies=usd"
	
	client := &http.Client{
		Timeout: 5 * time.Second,
	}
	
	resp, err := client.Get(url)
	if err != nil {
		log.Printf("Error fetching ETH price: %v", err)
		return 0
	}
	defer resp.Body.Close()
	
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Printf("Error reading ETH price response: %v", err)
		return 0
	}
	
	var priceData CoinGeckoPriceResponse
	if err := json.Unmarshal(body, &priceData); err != nil {
		log.Printf("Error parsing ETH price response: %v", err)
		return 0
	}
	
	return priceData.Ethereum.USD
}