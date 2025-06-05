package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/poet-crypto/cryptocontroller/internal/config"
	"github.com/poet-crypto/cryptocontroller/internal/distributor"
	"github.com/poet-crypto/cryptocontroller/internal/ethereum"
	"github.com/poet-crypto/cryptocontroller/internal/monitor"
	"github.com/poet-crypto/cryptocontroller/internal/rabbitmq"
	"github.com/poet-crypto/cryptocontroller/internal/wallet"
)

func main() {
	log.Println("Starting Poet Crypto Controller...")

	// Load .env file
	if err := godotenv.Load(); err != nil {
		log.Printf("Warning: .env file not found: %v", err)
	}

	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	// Initialize HD wallet
	walletManager, err := wallet.NewManager(cfg.Wallet)
	if err != nil {
		log.Fatalf("Failed to initialize wallet: %v", err)
	}

	// Initialize Ethereum client
	ethClient, err := ethereum.NewClient(cfg.Ethereum)
	if err != nil {
		log.Fatalf("Failed to connect to Ethereum: %v", err)
	}

	// Initialize RabbitMQ consumer
	rabbitConsumer, err := rabbitmq.NewConsumer(cfg.RabbitMQ, cfg.Ethereum, walletManager, ethClient)
	if err != nil {
		log.Fatalf("Failed to initialize RabbitMQ consumer: %v", err)
	}

	// Start consumer first to establish connection
	go rabbitConsumer.Start()
	
	// Wait for RabbitMQ connection to be ready
	log.Println("Waiting for RabbitMQ connection...")
	for i := 0; i < 10; i++ {
		time.Sleep(1 * time.Second)
		if rabbitConsumer.GetChannel() != nil {
			log.Println("RabbitMQ connection established")
			break
		}
		if i == 9 {
			log.Fatalf("Failed to establish RabbitMQ connection after 10 seconds")
		}
	}

	// Initialize USDC monitor
	var usdcMonitor *monitor.USDCMonitor
	usdcMonitor, err = monitor.NewUSDCMonitor(cfg.Ethereum, rabbitConsumer.GetChannel())
	if err != nil {
		log.Fatalf("Failed to initialize USDC monitor: %v", err)
	}

	// Initialize USDC distributor  
	usdcDistributor, err := distributor.NewUSDCDistributor(cfg.Ethereum, ethClient.GetRPCClient(), walletManager, rabbitConsumer.GetChannel())
	if err != nil {
		log.Fatalf("Failed to initialize USDC distributor: %v", err)
	}

	// Connect consumer with monitor and distributor
	rabbitConsumer.SetUSDCMonitor(usdcMonitor)
	rabbitConsumer.SetUSDCDistributor(usdcDistributor)

	// Start remaining services
	go usdcMonitor.Start()
	
	// Start distributor and handle potential errors
	go func() {
		if err := usdcDistributor.Start(); err != nil {
			log.Printf("Failed to start USDC distributor: %v", err)
		}
	}()

	// Show system wallet address for funding
	systemWallet, err := walletManager.GetSystemWallet()
	if err != nil {
		log.Printf("Warning: Could not get system wallet address: %v", err)
	} else {
		log.Printf("System Wallet Address (for ETH funding): %s", systemWallet.Address.Hex())
	}

	log.Println("Crypto Controller started successfully")
	log.Printf("Network: %s (Chain ID: %d)", cfg.Ethereum.Network, cfg.Ethereum.ChainID)
	log.Printf("USDC Contract: %s", cfg.Ethereum.USDCContract)
	log.Printf("Gas Price Buffer: %.1f%%", cfg.Ethereum.GasPriceBuffer*100)
	log.Printf("Listening for payment calculations on vhost: %s", cfg.RabbitMQ.VHost)

	// Wait for interrupt signal to gracefully shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down Crypto Controller...")
	
	// Create context with timeout for graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	
	// Stop services with timeout
	done := make(chan bool, 1)
	go func() {
		rabbitConsumer.Stop()
		if usdcMonitor != nil {
			usdcMonitor.Stop()
		}
		if usdcDistributor != nil {
			usdcDistributor.Stop()
		}
		done <- true
	}()
	
	select {
	case <-done:
		log.Println("Crypto Controller stopped gracefully")
	case <-ctx.Done():
		log.Println("Shutdown timeout reached, forcing exit")
	}
}