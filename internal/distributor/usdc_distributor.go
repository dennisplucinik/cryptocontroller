package distributor

import (
	"context"
	"crypto/ecdsa"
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
	"github.com/poet-crypto/cryptocontroller/internal/gas"
	"github.com/poet-crypto/cryptocontroller/internal/wallet"
	"github.com/poet-crypto/cryptocontroller/pkg/models"
	"github.com/rabbitmq/amqp091-go"
)

// USDCDistributor handles automatic payment distribution
type USDCDistributor struct {
	cfg           config.EthereumConfig
	ethClient     *ethclient.Client
	walletManager *wallet.Manager
	rabbitChannel *amqp091.Channel
	usdcABI       abi.ABI
	stopCh        chan bool
	retryDelays   map[string]time.Time // Track retry delays per payment
	retryMutex    sync.RWMutex         // Protect retry delays map
	ethTxTracker  map[string]string    // Track ETH funding transactions: paymentID -> txHash
	ethTxMutex    sync.RWMutex         // Protect ETH transaction tracker
	gasFetcher    *gas.GasPriceFetcher // Smart gas price fetcher
}

// USDC contract ABI for transfer function
const usdcTransferABI = `[
	{
		"constant": false,
		"inputs": [
			{"name": "_to", "type": "address"},
			{"name": "_value", "type": "uint256"}
		],
		"name": "transfer",
		"outputs": [{"name": "", "type": "bool"}],
		"type": "function"
	},
	{
		"constant": true,
		"inputs": [{"name": "_owner", "type": "address"}],
		"name": "balanceOf",
		"outputs": [{"name": "balance", "type": "uint256"}],
		"type": "function"
	}
]`

// UpdateRabbitChannel updates the RabbitMQ channel (for reconnection scenarios)
func (d *USDCDistributor) UpdateRabbitChannel(channel *amqp091.Channel) {
	d.rabbitChannel = channel
	log.Printf("USDCDistributor: RabbitMQ channel updated")
}

// NewUSDCDistributor creates a new USDC distributor
func NewUSDCDistributor(cfg config.EthereumConfig, ethClient *ethclient.Client, walletManager *wallet.Manager, rabbitChannel *amqp091.Channel) (*USDCDistributor, error) {
	// Parse USDC ABI
	parsedABI, err := abi.JSON(strings.NewReader(usdcTransferABI))
	if err != nil {
		return nil, fmt.Errorf("failed to parse USDC ABI: %w", err)
	}

	return &USDCDistributor{
		cfg:           cfg,
		ethClient:     ethClient,
		walletManager: walletManager,
		rabbitChannel: rabbitChannel,
		usdcABI:       parsedABI,
		stopCh:        make(chan bool),
		retryDelays:   make(map[string]time.Time),
		ethTxTracker:  make(map[string]string),
		gasFetcher:    gas.NewGasPriceFetcher(cfg.Network),
	}, nil
}

// Start begins listening for distribution requests
func (d *USDCDistributor) Start() error {
	log.Println("Starting USDC distributor...")

	// Check if channel is available
	if d.rabbitChannel == nil {
		return fmt.Errorf("RabbitMQ channel is not available")
	}

	// Declare the payment.distribute queue
	_, err := d.rabbitChannel.QueueDeclare(
		"payment.distribute", // queue name
		true,                 // durable
		false,                // auto-delete
		false,                // exclusive
		false,                // no-wait
		nil,                  // arguments
	)
	if err != nil {
		return fmt.Errorf("failed to declare distribution queue: %w", err)
	}

	// Set QoS to handle one distribution at a time
	err = d.rabbitChannel.Qos(1, 0, false)
	if err != nil {
		return fmt.Errorf("failed to set QoS: %w", err)
	}

	// Start consuming distribution requests
	msgs, err := d.rabbitChannel.Consume(
		"payment.distribute", // queue
		"usdc-distributor",   // consumer tag
		false,                // auto-ack (we'll ack manually)
		false,                // exclusive
		false,                // no-local
		false,                // no-wait
		nil,                  // args
	)
	if err != nil {
		return fmt.Errorf("failed to consume distribution messages: %w", err)
	}

	log.Println("Waiting for distribution requests...")

	// Process distribution requests
	go func() {
		for {
			select {
			case msg, ok := <-msgs:
				if !ok {
					log.Println("Distribution message channel closed")
					return
				}
				d.handleDistributionRequest(msg)
			case <-d.stopCh:
				log.Println("Stopping USDC distributor...")
				return
			}
		}
	}()

	return nil
}

// handleDistributionRequest processes a payment distribution request
func (d *USDCDistributor) handleDistributionRequest(msg amqp091.Delivery) {

	// Parse request
	var request models.PaymentDistributionRequest
	if err := json.Unmarshal(msg.Body, &request); err != nil {
		log.Printf("Failed to parse distribution request: %v", err)
		msg.Nack(false, false) // Don't requeue malformed messages
		return
	}

	// Check if we need to apply backoff delay
	d.retryMutex.RLock()
	nextAllowedTime, exists := d.retryDelays[request.PaymentID]
	d.retryMutex.RUnlock()
	
	if exists && time.Now().Before(nextAllowedTime) {
		msg.Nack(false, true) // Requeue for retry after delay
		return
	}

	log.Printf("Processing distribution for payment %s: %.6f USDC", request.PaymentID, request.TotalAmount)

	// Execute the distribution
	success := d.executeDistribution(request)
	
	if success {
		log.Printf("Distribution completed successfully for payment %s", request.PaymentID)
		// Remove from retry and ETH tracking on success
		d.retryMutex.Lock()
		delete(d.retryDelays, request.PaymentID)
		d.retryMutex.Unlock()
		
		d.ethTxMutex.Lock()
		delete(d.ethTxTracker, request.PaymentID)
		d.ethTxMutex.Unlock()
		
		msg.Ack(false)
	} else {
		log.Printf("Distribution failed for payment %s, will retry with backoff", request.PaymentID)
		
		// Apply exponential backoff: start with 5 seconds, max 60 seconds
		d.retryMutex.Lock()
		_, exists := d.retryDelays[request.PaymentID]
		if exists {
			// Existing failure - increase delay
			d.retryDelays[request.PaymentID] = time.Now().Add(30 * time.Second) // 30s delay for retries
		} else {
			// First failure - short delay
			d.retryDelays[request.PaymentID] = time.Now().Add(5 * time.Second) // 5s initial delay
		}
		d.retryMutex.Unlock()
		
		msg.Nack(false, true) // Requeue for retry
	}
}

// executeDistribution performs the actual USDC transfers with partial execution support
func (d *USDCDistributor) executeDistribution(request models.PaymentDistributionRequest) bool {
	fromAddress := common.HexToAddress(request.FromAddress)
	
	log.Printf("Executing distribution for payment %s:", request.PaymentID)
	log.Printf("  Author transfer done: %t", request.DistributionPlan.AuthorTransferDone)
	log.Printf("  System transfer done: %t", request.DistributionPlan.SystemTransferDone)
	
	// Check if both transfers are already completed
	if request.DistributionPlan.AuthorTransferDone && request.DistributionPlan.SystemTransferDone {
		log.Printf("Distribution already completed for payment %s", request.PaymentID)
		return true
	}
	
	// Determine transfer states from balance (since RabbitMQ doesn't persist state)
	// This is a safety mechanism to detect partial completion from previous attempts
	authorTransferDone := request.DistributionPlan.AuthorTransferDone
	systemTransferDone := request.DistributionPlan.SystemTransferDone
	
	// Get system wallet for gas funding
	systemWallet, err := d.walletManager.GetSystemWallet()
	if err != nil {
		log.Printf("Failed to get system wallet: %v", err)
		return false
	}

	// Check current USDC balance
	balance, err := d.getUSDCBalance(fromAddress)
	if err != nil {
		log.Printf("Failed to get USDC balance for %s: %v", fromAddress.Hex(), err)
		return false
	}

	log.Printf("Current USDC balance at %s: %.6f USDC", fromAddress.Hex(), balance)

	// Detect partial completion by comparing current balance with expected states
	// Account for gas consumption during transfers - use wider tolerance range
	tolerance := 0.1 // Generous tolerance to account for gas consumption during transfers
	
	expectedAfterAuthor := request.TotalAmount - request.DistributionPlan.AuthorAmount
	
	
	// Auto-detect author transfer completion with gas consumption tolerance
	// If balance is significantly less than total but more than what system needs alone
	if !authorTransferDone && balance < (request.TotalAmount - tolerance) {
		// Calculate system amount without gas fees (pure 30% of poem price)
		// SystemAmount includes gas compensation, but we need to compare with just the transfer amount
		systemTransferAmount := request.DistributionPlan.SystemAmount - request.DistributionPlan.SystemGasFee
		
		// Check if remaining balance is roughly what we expect for system transfer (with some gas tolerance)
		if balance >= (systemTransferAmount - tolerance) {
			log.Printf("Auto-detected: Author transfer completed (balance %.6f >= systemTransferAmount %.6f)", 
				balance, systemTransferAmount)
			authorTransferDone = true
		}
	}
	
	// Auto-detect system transfer completion  
	if !systemTransferDone && balance < (expectedAfterAuthor - tolerance) && balance < tolerance {
		log.Printf("Auto-detected: System transfer appears completed (balance %.6f ≈ 0)", balance)
		systemTransferDone = true
	}
	
	// Calculate required balance based on detected/current transfer states
	requiredBalance := 0.0
	if !authorTransferDone {
		requiredBalance += request.DistributionPlan.AuthorAmount
	}
	if !systemTransferDone {
		requiredBalance += request.DistributionPlan.SystemAmount
	}
	
	log.Printf("Required balance for remaining transfers: %.6f USDC (authorDone=%t, systemDone=%t)", 
		requiredBalance, authorTransferDone, systemTransferDone)

	// Calculate adaptive tolerance based on actual gas consumption
	// If author transfer is done, calculate how much gas was actually spent
	adaptiveTolerance := tolerance
	if authorTransferDone {
		// Expected balance after author transfer (without gas consumption)
		expectedAfterAuthor := request.TotalAmount - request.DistributionPlan.AuthorAmount
		// Actual gas consumed = expected - actual balance
		actualGasConsumed := expectedAfterAuthor - balance
		if actualGasConsumed > 0 {
			adaptiveTolerance = actualGasConsumed + 0.1 // Add small buffer
		}
	}
	
	requiredWithTolerance := requiredBalance - adaptiveTolerance
	
	
	if balance < requiredWithTolerance {
		log.Printf("Insufficient balance: have %.6f, need %.6f for remaining transfers (with %.6f adaptive tolerance)", 
			balance, requiredBalance, adaptiveTolerance)
		return false
	}

	// Get gas price once for consistent calculations
	gasPrice, err := d.gasFetcher.GetRecommendedGasPrice("fast")
	if err != nil {
		log.Printf("Failed to get gas price for distribution, using fallback: %v", err)
		gasPrice = big.NewInt(25000000000) // 25 Gwei fallback
	}
	
	// Calculate minimum ETH needed using the same gas price
	minETHNeeded := d.calculateMinETHNeededWithGasPrice(authorTransferDone, systemTransferDone, gasPrice)
	
	// Fund payment wallet with exact gas amount needed (improved with smart ETH checking)
	if !d.fundPaymentWalletWithGas(fromAddress, systemWallet, request.PaymentID) {
		log.Printf("ETH funding transaction failed or timed out, will wait for ETH balance confirmation")
	}
	
	// Smart ETH balance checking - wait for sufficient ETH before proceeding
	if !d.ensureETHFunded(fromAddress, minETHNeeded, request.PaymentID) {
		log.Printf("Failed to ensure sufficient ETH funding for payment %s", request.PaymentID)
		return false
	}
	
	log.Printf("ETH funding confirmed, proceeding with USDC transfers for payment %s", request.PaymentID)

	// Get payment wallet private key for USDC transfers
	paymentPrivateKey, err := d.walletManager.GetPrivateKey(fromAddress)
	if err != nil {
		log.Printf("Failed to get payment wallet private key: %v", err)
		return false
	}

	// Get base nonce for sequential transactions
	baseNonce, err := d.ethClient.NonceAt(context.Background(), fromAddress, nil)
	if err != nil {
		log.Printf("Failed to get base nonce: %v", err)
		return false
	}
	
	currentNonce := baseNonce
	log.Printf("Starting transactions with base nonce: %d", baseNonce)

	// Execute author transfer if not done (using detected state)
	if !authorTransferDone {
		log.Printf("Executing author transfer: %.6f USDC", request.DistributionPlan.AuthorAmount)
		authorSuccess := d.transferUSDCWithNonce(paymentPrivateKey, fromAddress, request.AuthorAddress, request.DistributionPlan.AuthorAmount, currentNonce)
		if !authorSuccess {
			log.Printf("Failed to transfer author payment")
			return false
		}
		log.Printf("Author transfer completed successfully")
		authorTransferDone = true
		currentNonce++ // Increment for next transaction
	} else {
		log.Printf("Author transfer already completed (skipping)")
	}

	// Execute system transfer if not done (using detected state)
	if !systemTransferDone {
		// Always get current balance to transfer exact remaining amount
		// This accounts for gas consumption from author transfer
		currentBalance, err := d.getUSDCBalance(fromAddress)
		if err != nil {
			log.Printf("Failed to get current balance for system transfer: %v", err)
			return false
		}
		
		log.Printf("Executing system transfer: %.6f USDC (planned: %.6f USDC, actual balance: %.6f USDC)", 
			currentBalance, request.DistributionPlan.SystemAmount, currentBalance)
		
		if currentBalance < 0.000001 {
			log.Printf("No remaining balance for system transfer")
			systemTransferDone = true
		} else {
			systemSuccess := d.transferUSDCWithNonce(paymentPrivateKey, fromAddress, request.SystemAddress, currentBalance, currentNonce)
			if !systemSuccess {
				log.Printf("Failed to transfer system payment")
				return false
			}
			log.Printf("System transfer completed successfully")
			systemTransferDone = true
		}
	} else {
		log.Printf("System transfer already completed (skipping)")
	}
	
	// Verify both transfers are now completed
	if !authorTransferDone || !systemTransferDone {
		log.Printf("WARNING: Distribution incomplete - author: %t, system: %t", authorTransferDone, systemTransferDone)
		return false
	}

	log.Printf("Distribution fully completed for payment %s", request.PaymentID)
	
	// Return any remaining ETH to system wallet
	d.returnRemainingETH(fromAddress, systemWallet, request.PaymentID)
	
	return true
}

// transferUSDC sends USDC from one address to another and returns transaction hash
func (d *USDCDistributor) transferUSDC(privateKey *ecdsa.PrivateKey, fromAddress common.Address, toAddressHex string, amount float64) bool {
	// Get nonce automatically
	nonce, err := d.ethClient.NonceAt(context.Background(), fromAddress, nil)
	if err != nil {
		log.Printf("Failed to get nonce: %v", err)
		return false
	}
	return d.transferUSDCWithNonce(privateKey, fromAddress, toAddressHex, amount, nonce)
}

// transferUSDCWithNonce sends USDC with specific nonce for sequential transactions
func (d *USDCDistributor) transferUSDCWithNonce(privateKey *ecdsa.PrivateKey, fromAddress common.Address, toAddressHex string, amount float64, nonce uint64) bool {
	toAddress := common.HexToAddress(toAddressHex)
	
	// Convert amount to USDC units (6 decimals)
	amountWei := new(big.Int)
	amountWei.SetInt64(int64(amount * 1e6))

	log.Printf("Transferring %.6f USDC from %s to %s", amount, fromAddress.Hex(), toAddress.Hex())

	// Double-check balance before transfer to avoid "amount exceeds balance" errors
	currentBalance, err := d.getUSDCBalance(fromAddress)
	if err != nil {
		log.Printf("Failed to verify balance before transfer: %v", err)
		return false
	}
	
	if currentBalance < amount {
		log.Printf("ERROR: Insufficient balance for transfer - have %.6f USDC, trying to transfer %.6f USDC", currentBalance, amount)
		return false
	}
	
	log.Printf("Balance verified: %.6f USDC available for transfer of %.6f USDC", currentBalance, amount)

	// Get smart gas price for fast confirmation
	gasPrice, err := d.gasFetcher.GetRecommendedGasPrice("fast")
	if err != nil {
		log.Printf("Failed to get smart gas price, using fallback: %v", err)
		// Fallback to conservative gas price
		gasPrice = big.NewInt(30000000000) // 30 Gwei
	}
	
	log.Printf("Using smart gas price for USDC transfer: %s wei (%.2f Gwei)", gasPrice.String(), float64(gasPrice.Uint64())/1e9)
	
	log.Printf("Using gas price: %s wei (50%% buffer applied)", gasPrice.String())
	log.Printf("Using provided nonce: %d", nonce)

	// Pack transfer function call
	transferData, err := d.usdcABI.Pack("transfer", toAddress, amountWei)
	if err != nil {
		log.Printf("Failed to pack transfer data: %v", err)
		return false
	}

	// Create transaction
	usdcContract := common.HexToAddress(d.cfg.USDCContract)
	gasLimit := uint64(65000) // Gas limit for USDC transfer

	tx := types.NewTransaction(nonce, usdcContract, big.NewInt(0), gasLimit, gasPrice, transferData)

	// Get chain ID
	chainID, err := d.ethClient.NetworkID(context.Background())
	if err != nil {
		log.Printf("Failed to get chain ID: %v", err)
		return false
	}

	// Sign transaction
	signedTx, err := types.SignTx(tx, types.NewEIP155Signer(chainID), privateKey)
	if err != nil {
		log.Printf("Failed to sign transaction: %v", err)
		return false
	}

	// Send transaction
	log.Printf("Attempting to send USDC transaction with nonce %d, gas price %s, gas limit %d", 
		nonce, gasPrice.String(), gasLimit)
	
	err = d.ethClient.SendTransaction(context.Background(), signedTx)
	if err != nil {
		log.Printf("Failed to send USDC transaction: %v", err)
		log.Printf("Transaction details: hash=%s, nonce=%d, gasPrice=%s, gasLimit=%d", 
			signedTx.Hash().Hex(), nonce, gasPrice.String(), gasLimit)
		return false
	}

	log.Printf("USDC transfer transaction sent successfully: %s", signedTx.Hash().Hex())

	// Wait for confirmation with longer timeout for mainnet
	timeout := 120 * time.Second
	if d.cfg.Network == "mainnet" {
		timeout = 600 * time.Second // 10 minutes for mainnet
	}
	return d.waitForConfirmation(signedTx.Hash(), timeout)
}

// fundPaymentWalletWithGas sends exact gas amount from system wallet to payment wallet
func (d *USDCDistributor) fundPaymentWalletWithGas(paymentAddress common.Address, systemWallet *wallet.GeneratedWallet, paymentID string) bool {
	// Check if payment wallet already has enough ETH
	ethBalance, err := d.ethClient.BalanceAt(context.Background(), paymentAddress, nil)
	if err != nil {
		log.Printf("Failed to check ETH balance: %v", err)
		return false
	}

	// Get smart gas price for ETH funding calculation
	gasPrice, err := d.gasFetcher.GetRecommendedGasPrice("fast")
	if err != nil {
		log.Printf("Failed to get smart gas price for ETH funding, using fallback: %v", err)
		// Fallback to conservative gas price
		gasPrice = big.NewInt(30000000000) // 30 Gwei
	}
	
	log.Printf("Using smart gas price for ETH funding calculation: %s wei (%.2f Gwei)", gasPrice.String(), float64(gasPrice.Uint64())/1e9)

	// Calculate gas needed for 2 USDC transfers (author + system)
	usdcTransferGas := uint64(65000) // Gas limit for USDC transfer
	totalGasNeeded := usdcTransferGas * 2 // 2 transfers
	
	// Apply gas price buffer (20%)
	bufferedGasPrice := new(big.Int).Mul(gasPrice, big.NewInt(120))
	bufferedGasPrice = bufferedGasPrice.Div(bufferedGasPrice, big.NewInt(100))
	
	// Calculate total ETH needed
	ethNeeded := new(big.Int).Mul(big.NewInt(int64(totalGasNeeded)), bufferedGasPrice)
	
	log.Printf("Gas calculation: %d gas × %s wei = %s wei ETH needed", 
		totalGasNeeded, bufferedGasPrice.String(), ethNeeded.String())

	// Check if already has enough
	if ethBalance.Cmp(ethNeeded) >= 0 {
		log.Printf("Payment wallet already has enough ETH: %s wei", ethBalance.String())
		return true
	}

	// Calculate how much additional ETH is needed
	additionalETHNeeded := new(big.Int).Sub(ethNeeded, ethBalance)
	log.Printf("Payment wallet has %s wei, needs %s wei total, sending additional %s wei", 
		ethBalance.String(), ethNeeded.String(), additionalETHNeeded.String())

	// Check if we already have a pending ETH transaction for this payment
	d.ethTxMutex.RLock()
	existingTxHash, exists := d.ethTxTracker[paymentID]
	d.ethTxMutex.RUnlock()
	
	if exists {
		log.Printf("Found existing ETH funding transaction for payment %s: %s", paymentID, existingTxHash)
		// Check status of existing transaction
		if d.checkETHTransactionStatus(existingTxHash) {
			log.Printf("Existing ETH transaction confirmed: %s", existingTxHash)
			// Remove from tracker since it's confirmed
			d.ethTxMutex.Lock()
			delete(d.ethTxTracker, paymentID)
			d.ethTxMutex.Unlock()
			
			// Re-check balance after confirmed transaction - gas price might have risen
			updatedBalance, err := d.ethClient.BalanceAt(context.Background(), paymentAddress, nil)
			if err != nil {
				log.Printf("Failed to re-check ETH balance after confirmation: %v", err)
				return false
			}
			
			// Check if we now have enough ETH
			if updatedBalance.Cmp(ethNeeded) >= 0 {
				log.Printf("ETH funding now sufficient after confirmation: %s wei", updatedBalance.String())
				return true
			}
			
			// Still insufficient - send additional ETH
			stillNeeded := new(big.Int).Sub(ethNeeded, updatedBalance)
			log.Printf("ETH still insufficient after confirmation. Current: %s wei, need: %s wei, sending additional: %s wei", 
				updatedBalance.String(), ethNeeded.String(), stillNeeded.String())
			
			// Send additional ETH and track the new transaction
			txHash, success := d.sendETHWithTracking(systemWallet, paymentAddress, stillNeeded, paymentID)
			if success {
				// Store new transaction hash for tracking
				d.ethTxMutex.Lock()
				d.ethTxTracker[paymentID] = txHash
				d.ethTxMutex.Unlock()
				return true
			}
			return false
		}
		log.Printf("Existing ETH transaction still pending, not sending duplicate: %s", existingTxHash)
		return false // Don't send duplicate, let it retry later
	}
	
	// Send only the additional ETH amount needed and track the transaction
	txHash, success := d.sendETHWithTracking(systemWallet, paymentAddress, additionalETHNeeded, paymentID)
	if success {
		// Store transaction hash for tracking
		d.ethTxMutex.Lock()
		d.ethTxTracker[paymentID] = txHash
		d.ethTxMutex.Unlock()
		return true
	}
	return false
}

// checkETHTransactionStatus checks if an ETH transaction is confirmed
func (d *USDCDistributor) checkETHTransactionStatus(txHashHex string) bool {
	txHash := common.HexToHash(txHashHex)
	
	// Check transaction receipt
	receipt, err := d.ethClient.TransactionReceipt(context.Background(), txHash)
	if err != nil {
		// Transaction not found or still pending
		return false
	}
	
	// Check if transaction was successful
	return receipt.Status == 1
}

// sendETHWithTracking sends ETH and returns transaction hash and success status
func (d *USDCDistributor) sendETHWithTracking(systemWallet *wallet.GeneratedWallet, toAddress common.Address, amount *big.Int, paymentID string) (string, bool) {
	// Get nonce for system wallet
	nonce, err := d.ethClient.PendingNonceAt(context.Background(), systemWallet.Address)
	if err != nil {
		log.Printf("Failed to get system wallet nonce: %v", err)
		return "", false
	}

	// Get smart gas price for ETH transfers (use fast priority to match calculation)
	gasPrice, err := d.gasFetcher.GetRecommendedGasPrice("fast")
	if err != nil {
		log.Printf("Failed to get smart gas price for ETH transfer, using fallback: %v", err)
		// Fallback to conservative gas price
		gasPrice = big.NewInt(25000000000) // 25 Gwei
	}
	
	log.Printf("Using smart gas price for ETH transfer: %s wei (%.2f Gwei)", gasPrice.String(), float64(gasPrice.Uint64())/1e9)

	// Create ETH transfer transaction
	gasLimit := uint64(21000) // Standard ETH transfer gas
	tx := types.NewTransaction(nonce, toAddress, amount, gasLimit, gasPrice, nil)

	// Get chain ID
	chainID, err := d.ethClient.NetworkID(context.Background())
	if err != nil {
		log.Printf("Failed to get chain ID: %v", err)
		return "", false
	}

	// Sign transaction with system wallet
	signedTx, err := types.SignTx(tx, types.NewEIP155Signer(chainID), systemWallet.PrivateKey)
	if err != nil {
		log.Printf("Failed to sign ETH transfer: %v", err)
		return "", false
	}

	// Send transaction
	err = d.ethClient.SendTransaction(context.Background(), signedTx)
	if err != nil {
		log.Printf("Failed to send ETH transfer: %v", err)
		return "", false
	}

	log.Printf("ETH funding transaction sent: %s (amount: %s wei) for payment %s", signedTx.Hash().Hex(), amount.String(), paymentID)

	// Don't wait for confirmation here - just return the hash for tracking
	// The system will check status on retry
	return signedTx.Hash().Hex(), true
}

// sendETH sends ETH from system wallet to payment wallet (legacy function, kept for compatibility)
func (d *USDCDistributor) sendETH(systemWallet *wallet.GeneratedWallet, toAddress common.Address, amount *big.Int) bool {
	// Get nonce for system wallet
	nonce, err := d.ethClient.PendingNonceAt(context.Background(), systemWallet.Address)
	if err != nil {
		log.Printf("Failed to get system wallet nonce: %v", err)
		return false
	}

	// Get smart gas price for ETH transfers 
	gasPrice, err := d.gasFetcher.GetRecommendedGasPrice("standard")
	if err != nil {
		log.Printf("Failed to get smart gas price for ETH transfer, using fallback: %v", err)
		// Fallback to conservative gas price
		gasPrice = big.NewInt(25000000000) // 25 Gwei
	}
	
	log.Printf("Using smart gas price for ETH transfer: %s wei (%.2f Gwei)", gasPrice.String(), float64(gasPrice.Uint64())/1e9)

	// Create ETH transfer transaction
	gasLimit := uint64(21000) // Standard ETH transfer gas
	tx := types.NewTransaction(nonce, toAddress, amount, gasLimit, gasPrice, nil)

	// Get chain ID
	chainID, err := d.ethClient.NetworkID(context.Background())
	if err != nil {
		log.Printf("Failed to get chain ID: %v", err)
		return false
	}

	// Sign transaction with system wallet
	signedTx, err := types.SignTx(tx, types.NewEIP155Signer(chainID), systemWallet.PrivateKey)
	if err != nil {
		log.Printf("Failed to sign ETH transfer: %v", err)
		return false
	}

	// Send transaction
	err = d.ethClient.SendTransaction(context.Background(), signedTx)
	if err != nil {
		log.Printf("Failed to send ETH transfer: %v", err)
		return false
	}

	log.Printf("ETH funding transaction sent: %s (amount: %s wei)", signedTx.Hash().Hex(), amount.String())

	// Wait for confirmation with longer timeout for mainnet
	timeout := 120 * time.Second
	if d.cfg.Network == "mainnet" {
		timeout = 600 * time.Second // 10 minutes for mainnet
	}
	return d.waitForConfirmation(signedTx.Hash(), timeout)
}

// waitForConfirmation waits for transaction to be mined
func (d *USDCDistributor) waitForConfirmation(txHash common.Hash, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	log.Printf("Waiting for transaction confirmation: %s", txHash.Hex())
	
	// Exponential backoff for checking: 0s, 2s, 4s, 8s, 16s, 32s, 64s (max)
	checkDelay := time.Duration(0)
	maxDelay := 64 * time.Second
	checkCount := 0

	for {
		select {
		case <-ctx.Done():
			log.Printf("Transaction confirmation timeout after %v: %s", timeout, txHash.Hex())
			// Don't immediately fail - check one more time for receipt
			receipt, err := d.ethClient.TransactionReceipt(context.Background(), txHash)
			if err == nil && receipt.Status == 1 {
				log.Printf("Transaction confirmed on final check: %s (block %d)", txHash.Hex(), receipt.BlockNumber.Uint64())
				return true
			}
			return false
		case <-time.After(checkDelay):
			// First check if transaction exists and get its status
			_, pending, err := d.ethClient.TransactionByHash(ctx, txHash)
			if err != nil {
				log.Printf("Cannot find transaction %s: %v (may be in private mempool)", txHash.Hex(), err)
				continue
			}
			
			if pending {
				// Only log on certain intervals to reduce spam
				if checkCount <= 6 || checkCount%10 == 0 {
					log.Printf("Transaction %s still pending...", txHash.Hex())
				}
				// Update delay for next check: exponential backoff
				checkCount++
				if checkCount == 1 {
					checkDelay = 2 * time.Second
				} else if checkDelay < maxDelay {
					checkDelay *= 2
				}
				continue
			}

			// If not pending, check for receipt
			receipt, err := d.ethClient.TransactionReceipt(ctx, txHash)
			if err != nil {
				log.Printf("Transaction found but no receipt yet: %s", txHash.Hex())
				// Update delay for next check
				checkCount++
				if checkCount == 1 {
					checkDelay = 2 * time.Second
				} else if checkDelay < maxDelay {
					checkDelay *= 2
				}
				continue
			}

			if receipt.Status == 1 {
				log.Printf("Transaction confirmed: %s (block %d, gas used: %d)", 
					txHash.Hex(), receipt.BlockNumber.Uint64(), receipt.GasUsed)
				return true
			} else {
				log.Printf("Transaction failed: %s (block %d)", txHash.Hex(), receipt.BlockNumber.Uint64())
				return false
			}
		}
	}
}

// getUSDCBalance gets USDC balance for an address
func (d *USDCDistributor) getUSDCBalance(address common.Address) (float64, error) {
	// Pack the balanceOf call
	data, err := d.usdcABI.Pack("balanceOf", address)
	if err != nil {
		return 0, fmt.Errorf("failed to pack balanceOf call: %w", err)
	}

	usdcContract := common.HexToAddress(d.cfg.USDCContract)

	// Call the contract
	result, err := d.ethClient.CallContract(context.Background(), ethereum.CallMsg{
		To:   &usdcContract,
		Data: data,
	}, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to call contract: %w", err)
	}

	// Unpack the result
	var balance *big.Int
	err = d.usdcABI.UnpackIntoInterface(&balance, "balanceOf", result)
	if err != nil {
		return 0, fmt.Errorf("failed to unpack result: %w", err)
	}

	// Convert to float (USDC has 6 decimals)
	return float64(balance.Int64()) / 1e6, nil
}

// ensureETHFunded waits for sufficient ETH balance before proceeding with USDC transfers
func (d *USDCDistributor) ensureETHFunded(address common.Address, minETHNeeded *big.Int, paymentID string) bool {
	maxAttempts := 30 // Maximum 30 attempts
	checkInterval := 3 * time.Second // Check every 3 seconds
	
	log.Printf("Ensuring ETH funding for payment %s (need: %s wei, max wait: %d seconds)", 
		paymentID, minETHNeeded.String(), maxAttempts*3)
	
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		// Check current ETH balance
		ethBalance, err := d.ethClient.BalanceAt(context.Background(), address, nil)
		if err != nil {
			log.Printf("Failed to check ETH balance (attempt %d/%d): %v", attempt, maxAttempts, err)
			if attempt == maxAttempts {
				return false
			}
			time.Sleep(checkInterval)
			continue
		}
		
		// Check if we have sufficient ETH
		if ethBalance.Cmp(minETHNeeded) >= 0 {
			log.Printf("ETH funding confirmed for payment %s: have %s wei, need %s wei (attempt %d/%d)", 
				paymentID, ethBalance.String(), minETHNeeded.String(), attempt, maxAttempts)
			return true
		}
		
		// Log progress every 5 attempts to avoid spam
		if attempt%5 == 0 || attempt == 1 {
			log.Printf("Waiting for ETH funding (attempt %d/%d): have %s wei, need %s wei", 
				attempt, maxAttempts, ethBalance.String(), minETHNeeded.String())
		}
		
		// Wait before next attempt (except on last attempt)
		if attempt < maxAttempts {
			time.Sleep(checkInterval)
		}
	}
	
	log.Printf("ETH funding timeout for payment %s after %d attempts (%d seconds)", 
		paymentID, maxAttempts, maxAttempts*3)
	return false
}

// calculateMinETHNeeded calculates minimum ETH needed for remaining USDC transfers
func (d *USDCDistributor) calculateMinETHNeeded(authorDone, systemDone bool) *big.Int {
	// Get current gas price for calculation
	gasPrice, err := d.gasFetcher.GetRecommendedGasPrice("fast")
	if err != nil {
		log.Printf("Failed to get gas price for ETH calculation, using fallback: %v", err)
		gasPrice = big.NewInt(25000000000) // 25 Gwei fallback
	}
	
	return d.calculateMinETHNeededWithGasPrice(authorDone, systemDone, gasPrice)
}

// calculateMinETHNeededWithGasPrice calculates minimum ETH needed with specific gas price
func (d *USDCDistributor) calculateMinETHNeededWithGasPrice(authorDone, systemDone bool, gasPrice *big.Int) *big.Int {
	// Calculate gas needed based on remaining transfers
	usdcTransferGas := uint64(65000) // Gas limit for USDC transfer
	transfersNeeded := 0
	
	if !authorDone {
		transfersNeeded++
	}
	if !systemDone {
		transfersNeeded++
	}
	
	if transfersNeeded == 0 {
		return big.NewInt(0) // No transfers needed
	}
	
	totalGas := uint64(transfersNeeded) * usdcTransferGas
	
	// Add 20% buffer for gas price fluctuations
	bufferedGasPrice := new(big.Int).Mul(gasPrice, big.NewInt(120))
	bufferedGasPrice = bufferedGasPrice.Div(bufferedGasPrice, big.NewInt(100))
	
	minETH := new(big.Int).Mul(big.NewInt(int64(totalGas)), bufferedGasPrice)
	
	log.Printf("Calculated min ETH needed: %d transfers × %d gas × %s wei = %s wei (using gas price %.2f Gwei)", 
		transfersNeeded, usdcTransferGas, bufferedGasPrice.String(), minETH.String(), float64(gasPrice.Uint64())/1e9)
	
	return minETH
}

// returnRemainingETH returns any remaining ETH from payment wallet to system wallet
func (d *USDCDistributor) returnRemainingETH(paymentAddress common.Address, systemWallet *wallet.GeneratedWallet, paymentID string) {
	// Check ETH balance on payment wallet
	ethBalance, err := d.ethClient.BalanceAt(context.Background(), paymentAddress, nil)
	if err != nil {
		log.Printf("Failed to check ETH balance for cleanup: %v", err)
		return
	}
	
	// Skip if balance is too small (less than gas cost for return transaction)
	if ethBalance.Cmp(big.NewInt(50000000000000000)) < 0 { // 0.05 ETH minimum
		log.Printf("Payment wallet %s has minimal ETH balance (%s wei), skipping return", 
			paymentAddress.Hex(), ethBalance.String())
		return
	}
	
	// Get smart gas price for return transaction
	gasPrice, err := d.gasFetcher.GetRecommendedGasPrice("fast")
	if err != nil {
		log.Printf("Failed to get gas price for ETH return, using fallback: %v", err)
		gasPrice = big.NewInt(25000000000) // 25 Gwei fallback
	}
	
	// Calculate gas cost for ETH transfer (21000 gas standard)
	gasLimit := uint64(21000)
	gasCost := new(big.Int).Mul(gasPrice, big.NewInt(int64(gasLimit)))
	
	// Calculate amount to return (balance - gas cost)
	returnAmount := new(big.Int).Sub(ethBalance, gasCost)
	
	// Skip if nothing left to return after gas
	if returnAmount.Cmp(big.NewInt(0)) <= 0 {
		log.Printf("Payment wallet %s: insufficient ETH to cover return gas cost", paymentAddress.Hex())
		return
	}
	
	// Get payment wallet private key
	paymentPrivateKey, err := d.walletManager.GetPrivateKey(paymentAddress)
	if err != nil {
		log.Printf("Failed to get private key for ETH return: %v", err)
		return
	}
	
	// Send remaining ETH to system wallet
	systemAddress := systemWallet.Address
	success := d.sendETHReturn(paymentPrivateKey, paymentAddress, systemAddress, returnAmount, gasPrice, gasLimit, paymentID)
	
	if success {
		log.Printf("Successfully returned %s wei ETH from payment %s to system wallet", 
			returnAmount.String(), paymentID)
	} else {
		log.Printf("Failed to return ETH from payment %s", paymentID)
	}
}

// sendETHReturn sends ETH from payment wallet back to system wallet
func (d *USDCDistributor) sendETHReturn(privateKey *ecdsa.PrivateKey, fromAddress, toAddress common.Address, amount, gasPrice *big.Int, gasLimit uint64, paymentID string) bool {
	// Get nonce
	nonce, err := d.ethClient.NonceAt(context.Background(), fromAddress, nil)
	if err != nil {
		log.Printf("Failed to get nonce for ETH return: %v", err)
		return false
	}
	
	// Create ETH transfer transaction
	tx := types.NewTransaction(nonce, toAddress, amount, gasLimit, gasPrice, nil)
	
	// Get chain ID
	chainID, err := d.ethClient.NetworkID(context.Background())
	if err != nil {
		log.Printf("Failed to get chain ID for ETH return: %v", err)
		return false
	}
	
	// Sign transaction
	signedTx, err := types.SignTx(tx, types.NewEIP155Signer(chainID), privateKey)
	if err != nil {
		log.Printf("Failed to sign ETH return transaction: %v", err)
		return false
	}
	
	// Send transaction
	err = d.ethClient.SendTransaction(context.Background(), signedTx)
	if err != nil {
		log.Printf("Failed to send ETH return transaction: %v", err)
		return false
	}
	
	log.Printf("ETH return transaction sent: %s (amount: %s wei) for payment %s", 
		signedTx.Hash().Hex(), amount.String(), paymentID)
	
	// Wait for confirmation with shorter timeout for cleanup operation
	timeout := 60 * time.Second
	if d.cfg.Network == "mainnet" {
		timeout = 180 * time.Second // 3 minutes for mainnet
	}
	
	return d.waitForConfirmation(signedTx.Hash(), timeout)
}

// Stop stops the distributor
func (d *USDCDistributor) Stop() {
	close(d.stopCh)
}