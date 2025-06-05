package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/big"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/poet-crypto/cryptocontroller/internal/config"
	"github.com/poet-crypto/cryptocontroller/pkg/models"
	"github.com/rabbitmq/amqp091-go"
)

// USDCMonitor monitors USDC transfers to payment addresses
type USDCMonitor struct {
	cfg              config.EthereumConfig
	ethClient        *ethclient.Client
	wsClient         *ethclient.Client
	rabbitChannel    *amqp091.Channel
	watchedAddresses map[string]*PaymentWatch // address -> payment info
	mutex           sync.RWMutex
	stopCh          chan bool
}

// PaymentWatch represents a payment address being monitored
type PaymentWatch struct {
	PaymentID     string
	PoemID        int
	Address       common.Address
	ExpectedAmount float64
	PoemPrice     float64 // Dynamic poem price (without gas fees)
	ExpiresAt     time.Time
	AuthorAddress string
	SystemAddress string
	UserSessionID string
}

// USDC Transfer event signature
const transferEventSignature = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

// UpdateRabbitChannel updates the RabbitMQ channel (for reconnection scenarios)
func (m *USDCMonitor) UpdateRabbitChannel(channel *amqp091.Channel) {
	m.rabbitChannel = channel
	log.Printf("USDCMonitor: RabbitMQ channel updated")
}

// NewUSDCMonitor creates a new USDC monitoring instance
func NewUSDCMonitor(cfg config.EthereumConfig, rabbitChannel *amqp091.Channel) (*USDCMonitor, error) {
	// Connect to Ethereum RPC
	ethClient, err := ethclient.Dial(cfg.RPCURL)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Ethereum RPC: %w", err)
	}

	// Connect to WebSocket for real-time monitoring
	wsClient, err := ethclient.Dial(cfg.WebSocketURL)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Ethereum WebSocket: %w", err)
	}

	return &USDCMonitor{
		cfg:              cfg,
		ethClient:        ethClient,
		wsClient:         wsClient,
		rabbitChannel:    rabbitChannel,
		watchedAddresses: make(map[string]*PaymentWatch),
		stopCh:          make(chan bool),
	}, nil
}

// AddPaymentWatch adds a new payment address to monitor
func (m *USDCMonitor) AddPaymentWatch(paymentID string, address common.Address, expectedAmount float64, poemPrice float64, expiresAt time.Time, authorAddress, systemAddress string) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	m.watchedAddresses[address.Hex()] = &PaymentWatch{
		PaymentID:      paymentID,
		Address:        address,
		ExpectedAmount: expectedAmount,
		PoemPrice:      poemPrice,
		ExpiresAt:      expiresAt,
		AuthorAddress:  authorAddress,
		SystemAddress:  systemAddress,
	}

	log.Printf("Started monitoring payment %s at address %s (poem: %.6f USDC, total: %.6f USDC, expires: %v)", 
		paymentID, address.Hex(), poemPrice, expectedAmount, expiresAt)
}

// RemovePaymentWatch removes a payment from monitoring (for cancellations)
func (m *USDCMonitor) RemovePaymentWatch(paymentID string, address common.Address) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	
	addressKey := address.Hex()
	if watch, exists := m.watchedAddresses[addressKey]; exists {
		if watch.PaymentID == paymentID {
			delete(m.watchedAddresses, addressKey)
			log.Printf("Removed payment watch: %s at %s (cancelled)", paymentID, address.Hex())
		} else {
			log.Printf("Payment ID mismatch for removal: expected %s, found %s", paymentID, watch.PaymentID)
		}
	} else {
		log.Printf("Payment watch not found for removal: %s at %s", paymentID, address.Hex())
	}
}

// AddPaymentWatchWithPoemData adds payment watch with poem info
func (m *USDCMonitor) AddPaymentWatchWithPoemData(paymentID string, poemID int, userSessionID string, address common.Address, expectedAmount float64, poemPrice float64, expiresAt time.Time, authorAddress, systemAddress string) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	m.watchedAddresses[address.Hex()] = &PaymentWatch{
		PaymentID:     paymentID,
		PoemID:        poemID,
		UserSessionID: userSessionID,
		Address:       address,
		ExpectedAmount: expectedAmount,
		PoemPrice:      poemPrice,
		ExpiresAt:     expiresAt,
		AuthorAddress: authorAddress,
		SystemAddress: systemAddress,
	}

	log.Printf("Started monitoring payment %s for poem %d at address %s (poem: %.6f USDC, total: %.6f USDC, expires: %v)", 
		paymentID, poemID, address.Hex(), poemPrice, expectedAmount, expiresAt)
}

// Start begins monitoring USDC transfers
func (m *USDCMonitor) Start() error {
	log.Println("Starting USDC payment monitor...")

	// Check for existing balances on startup
	go m.checkExistingBalances()

	// Start WebSocket monitoring for real-time events
	go m.monitorWebSocket()
	
	// Start periodic polling as backup
	go m.monitorPolling()
	
	// Start cleanup of expired payments
	go m.cleanupExpiredPayments()

	return nil
}

// monitorWebSocket monitors USDC transfers via WebSocket
func (m *USDCMonitor) monitorWebSocket() {
	for {
		select {
		case <-m.stopCh:
			return
		default:
			if err := m.subscribeToUSDCTransfers(); err != nil {
				log.Printf("WebSocket monitoring error: %v, retrying in 10 seconds...", err)
				time.Sleep(10 * time.Second)
			}
		}
	}
}

// subscribeToUSDCTransfers subscribes to USDC transfer events
func (m *USDCMonitor) subscribeToUSDCTransfers() error {
	ctx := context.Background()
	
	// USDC contract address
	usdcAddress := common.HexToAddress(m.cfg.USDCContract)
	
	// Create filter query for Transfer events
	query := ethereum.FilterQuery{
		Addresses: []common.Address{usdcAddress},
		Topics:    [][]common.Hash{{common.HexToHash(transferEventSignature)}},
	}

	// Subscribe to logs
	logs := make(chan types.Log)
	sub, err := m.wsClient.SubscribeFilterLogs(ctx, query, logs)
	if err != nil {
		return fmt.Errorf("failed to subscribe to logs: %w", err)
	}
	defer sub.Unsubscribe()

	log.Println("WebSocket subscription active for USDC transfers")

	for {
		select {
		case err := <-sub.Err():
			return fmt.Errorf("subscription error: %w", err)
		case vLog := <-logs:
			m.processTransferLog(vLog)
		case <-m.stopCh:
			return nil
		}
	}
}

// monitorPolling polls for USDC transfers as backup
func (m *USDCMonitor) monitorPolling() {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.pollUSDCBalances()
		case <-m.stopCh:
			return
		}
	}
}

// pollUSDCBalances checks USDC balances of watched addresses
func (m *USDCMonitor) pollUSDCBalances() {
	m.mutex.RLock()
	addresses := make([]*PaymentWatch, 0, len(m.watchedAddresses))
	for _, watch := range m.watchedAddresses {
		addresses = append(addresses, watch)
	}
	m.mutex.RUnlock()

	for _, watch := range addresses {
		balance, err := m.getUSDCBalance(watch.Address)
		if err != nil {
			log.Printf("Error checking USDC balance for %s: %v", watch.Address.Hex(), err)
			continue
		}

		if balance > 0 {
			log.Printf("USDC balance detected: %f USDC at %s", balance, watch.Address.Hex())
			m.handlePaymentReceived(watch, balance)
		}
	}
}

// processTransferLog processes a USDC transfer log event
func (m *USDCMonitor) processTransferLog(vLog types.Log) {
	// Parse transfer event: Transfer(address indexed from, address indexed to, uint256 value)
	if len(vLog.Topics) < 3 {
		return
	}

	toAddress := common.HexToAddress(vLog.Topics[2].Hex())
	
	// Check if this transfer is to one of our watched addresses
	m.mutex.RLock()
	watch, exists := m.watchedAddresses[toAddress.Hex()]
	m.mutex.RUnlock()

	if !exists {
		return
	}

	// Parse transfer amount (USDC has 6 decimals)
	amount := new(big.Int).SetBytes(vLog.Data)
	amountFloat := float64(amount.Int64()) / 1e6

	log.Printf("USDC transfer detected: %f USDC to %s (payment %s)", amountFloat, toAddress.Hex(), watch.PaymentID)
	
	m.handlePaymentReceived(watch, amountFloat)
}

// handlePaymentReceived processes a received payment
func (m *USDCMonitor) handlePaymentReceived(watch *PaymentWatch, amountReceived float64) {
	status := "pending"
	
	// Use tolerance for floating point comparison (0.000001 USDC = 1 wei in USDC terms)
	tolerance := 0.000001
	difference := amountReceived - watch.ExpectedAmount
	
	if difference >= -tolerance { // Allow for small floating point errors
		status = "completed"
		log.Printf("Payment %s completed: received %.6f USDC (expected %.6f USDC, diff: %.6f)", 
			watch.PaymentID, amountReceived, watch.ExpectedAmount, difference)
		
		// Trigger payment distribution
		m.triggerPaymentDistribution(watch, amountReceived)
		
		// Remove from monitoring
		m.mutex.Lock()
		delete(m.watchedAddresses, watch.Address.Hex())
		m.mutex.Unlock()
	} else {
		status = "partial"
		log.Printf("Payment %s partial: received %.6f USDC (expected %.6f USDC, missing: %.6f)", 
			watch.PaymentID, amountReceived, watch.ExpectedAmount, watch.ExpectedAmount - amountReceived)
	}

	// Send status update to Laravel
	m.sendPaymentStatusUpdate(watch.PaymentID, status, amountReceived, watch.Address.Hex())
}

// triggerPaymentDistribution initiates the payment distribution based on poem price only
func (m *USDCMonitor) triggerPaymentDistribution(watch *PaymentWatch, totalAmount float64) {
	// Calculate distribution: author gets percentage of POEM PRICE only, system gets remainder + gas
	// Author: configurable % of poem price (not total amount!)
	authorAmount := watch.PoemPrice * m.cfg.AuthorShare
	
	// System: everything else (remaining poem share + all gas compensation)
	systemAmount := totalAmount - authorAmount
	
	log.Printf("Payment distribution calculation:")
	log.Printf("  Poem price: %.6f USDC", watch.PoemPrice)
	log.Printf("  Total received (with gas): %.6f USDC", totalAmount)
	log.Printf("  Author share (%.1f%% of poem): %.6f USDC", m.cfg.AuthorShare*100, authorAmount)
	log.Printf("  System amount (remainder + gas): %.6f USDC", systemAmount)
	log.Printf("  Gas compensation included in system: %.6f USDC", totalAmount - watch.PoemPrice)

	// Calculate gas fee breakdown for detailed logging
	totalGasCompensation := totalAmount - watch.PoemPrice
	// For USDC transfers, gas is the same per transaction since same contract & gas limit
	authorGasFee := totalGasCompensation / 2  // Gas for author USDC transfer
	systemGasFee := totalGasCompensation / 2  // Gas for system USDC transfer
	
	distributionRequest := models.PaymentDistributionRequest{
		PaymentID:     watch.PaymentID,
		FromAddress:   watch.Address.Hex(),
		AuthorAddress: watch.AuthorAddress,
		SystemAddress: watch.SystemAddress,
		TotalAmount:   totalAmount,
		DistributionPlan: models.DistributionPlan{
			AuthorAmount: authorAmount,
			SystemAmount: systemAmount,
			AuthorGasFee: authorGasFee, // Gas fee breakdown for transparency
			SystemGasFee: systemGasFee, // Gas fee breakdown for transparency
		},
	}

	// Send distribution request via RabbitMQ
	if err := m.sendDistributionRequest(distributionRequest); err != nil {
		log.Printf("Failed to send distribution request for payment %s: %v", watch.PaymentID, err)
	}
}

// sendPaymentStatusUpdate sends payment status to Laravel via RabbitMQ
func (m *USDCMonitor) sendPaymentStatusUpdate(paymentID, status string, amountReceived float64, walletAddress ...string) {
	statusUpdate := struct {
		PaymentID      string    `json:"payment_id"`
		Status         string    `json:"status"`
		AmountReceived float64   `json:"amount_received"`
		WalletAddress  string    `json:"wallet_address,omitempty"`
		Timestamp      time.Time `json:"timestamp"`
	}{
		PaymentID:      paymentID,
		Status:         status,
		AmountReceived: amountReceived,
		Timestamp:      time.Now(),
	}
	
	if len(walletAddress) > 0 {
		statusUpdate.WalletAddress = walletAddress[0]
	}

	messageBody, err := json.Marshal(statusUpdate)
	if err != nil {
		log.Printf("Failed to marshal status update: %v", err)
		return
	}

	// Check if channel is available
	if m.rabbitChannel == nil || m.rabbitChannel.IsClosed() {
		log.Printf("RabbitMQ channel is closed, skipping status update for %s", paymentID)
		return
	}

	err = m.rabbitChannel.Publish(
		"",              // exchange
		"payment.status", // routing key
		false,           // mandatory
		false,           // immediate
		amqp091.Publishing{
			ContentType: "application/json",
			Body:        messageBody,
		},
	)

	if err != nil {
		log.Printf("Failed to publish status update: %v", err)
	} else {
		log.Printf("Sent payment status update: %s -> %s", paymentID, status)
	}
}

// sendDistributionRequest sends payment distribution request
func (m *USDCMonitor) sendDistributionRequest(request models.PaymentDistributionRequest) error {
	// Check if channel is available
	if m.rabbitChannel == nil || m.rabbitChannel.IsClosed() {
		log.Printf("RabbitMQ channel is closed, skipping distribution request for payment %s", request.PaymentID)
		return fmt.Errorf("RabbitMQ channel is closed")
	}

	messageBody, err := json.Marshal(request)
	if err != nil {
		return fmt.Errorf("failed to marshal distribution request: %w", err)
	}

	return m.rabbitChannel.Publish(
		"",                   // exchange
		"payment.distribute", // routing key
		false,               // mandatory
		false,               // immediate
		amqp091.Publishing{
			ContentType: "application/json",
			Body:        messageBody,
		},
	)
}

// getUSDCBalance gets USDC balance for an address
func (m *USDCMonitor) getUSDCBalance(address common.Address) (float64, error) {
	// USDC contract ABI for balanceOf function
	contractABI := `[{"constant":true,"inputs":[{"name":"_owner","type":"address"}],"name":"balanceOf","outputs":[{"name":"balance","type":"uint256"}],"type":"function"}]`
	
	parsedABI, err := abi.JSON(strings.NewReader(contractABI))
	if err != nil {
		return 0, fmt.Errorf("failed to parse ABI: %w", err)
	}

	// Pack the balanceOf call
	data, err := parsedABI.Pack("balanceOf", address)
	if err != nil {
		return 0, fmt.Errorf("failed to pack balanceOf call: %w", err)
	}

	// Call the contract
	usdcContractAddr := common.HexToAddress(m.cfg.USDCContract)
	log.Printf("Checking USDC balance for %s using contract %s", address.Hex(), usdcContractAddr.Hex())
	
	result, err := m.ethClient.CallContract(context.Background(), ethereum.CallMsg{
		To:   &usdcContractAddr,
		Data: data,
	}, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to call contract %s: %w", usdcContractAddr.Hex(), err)
	}

	// Check if result is empty (this is normal for addresses with 0 balance)
	if len(result) == 0 {
		log.Printf("Empty result from balanceOf call for %s (likely 0 balance)", address.Hex())
		return 0, nil
	}

	// Unpack the result
	var balance *big.Int
	err = parsedABI.UnpackIntoInterface(&balance, "balanceOf", result)
	if err != nil {
		return 0, fmt.Errorf("failed to unpack result: %w", err)
	}
	
	if balance == nil {
		return 0, nil
	}

	// Convert to float (USDC has 6 decimals)
	return float64(balance.Int64()) / 1e6, nil
}

// cleanupExpiredPayments removes expired payment watches
func (m *USDCMonitor) cleanupExpiredPayments() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			now := time.Now()
			m.mutex.Lock()
			for addr, watch := range m.watchedAddresses {
				if now.After(watch.ExpiresAt) {
					log.Printf("Payment %s expired, removing from monitoring", watch.PaymentID)
					m.sendPaymentStatusUpdate(watch.PaymentID, "expired", 0, watch.Address.Hex())
					delete(m.watchedAddresses, addr)
				}
			}
			m.mutex.Unlock()
		case <-m.stopCh:
			return
		}
	}
}

// checkExistingBalances proactively checks for USDC balances on monitored addresses
func (m *USDCMonitor) checkExistingBalances() {
	// Wait a moment for payment watches to be added
	time.Sleep(5 * time.Second)
	
	log.Println("Checking for existing USDC balances on monitored addresses...")
	
	m.mutex.RLock()
	addresses := make([]*PaymentWatch, 0, len(m.watchedAddresses))
	for _, watch := range m.watchedAddresses {
		addresses = append(addresses, watch)
	}
	m.mutex.RUnlock()
	
	for _, watch := range addresses {
		balance, err := m.getUSDCBalance(watch.Address)
		if err != nil {
			log.Printf("Error checking balance for %s: %v", watch.Address.Hex(), err)
			continue
		}
		
		if balance > 0 {
			log.Printf("Found existing USDC balance: %.6f USDC at %s for payment %s", 
				balance, watch.Address.Hex(), watch.PaymentID)
			m.handlePaymentReceived(watch, balance)
		}
	}
	
	log.Println("Finished checking existing balances")
}

// Stop stops the USDC monitor
func (m *USDCMonitor) Stop() {
	close(m.stopCh)
	if m.ethClient != nil {
		m.ethClient.Close()
	}
	if m.wsClient != nil {
		m.wsClient.Close()
	}
}