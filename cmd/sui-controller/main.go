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
	"github.com/poet-crypto/cryptocontroller/internal/rabbitmq"
	"github.com/poet-crypto/cryptocontroller/internal/sui"
)

func main() {
	log.Println("Starting Poet Crypto Sui Controller...")

	// Load .env file
	if err := godotenv.Load(); err != nil {
		log.Printf("Warning: .env file not found: %v", err)
	}

	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	// Initialize Sui client
	suiClient, err := sui.NewClient(&sui.Config{
		RPCURL:         cfg.Sui.RPCURL,
		FallbackRPCURL: cfg.Sui.FallbackRPCURL,
		Network:        cfg.Sui.Network,
		PackageID:      cfg.Sui.PackageID,
		ModuleName:     cfg.Sui.ModuleName,
		FunctionName:   cfg.Sui.FunctionName,
		TimeoutSeconds: cfg.Sui.TimeoutSecs,
	})
	if err != nil {
		log.Fatalf("Failed to connect to Sui: %v", err)
	}

	// Initialize RabbitMQ consumer (simplified for Sui)
	rabbitConsumer, err := rabbitmq.NewSuiConsumer(cfg.RabbitMQ, cfg.Sui)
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

	// Initialize Sui payment monitor
	suiMonitor, err := sui.NewMonitor(&sui.MonitorConfig{
		Client:          suiClient,
		RabbitChannel:   rabbitConsumer.GetChannel(),
		PollingInterval: time.Duration(cfg.Sui.PollingIntervalSecs) * time.Second,
	})
	if err != nil {
		log.Fatalf("Failed to initialize Sui monitor: %v", err)
	}

	// Connect consumer and monitor for payment validation
	rabbitConsumer.SetMonitor(suiMonitor)

	// Start Sui monitor
	go suiMonitor.Start()

	log.Println("Sui Controller started successfully")
	log.Printf("Network: %s", cfg.Sui.Network)
	log.Printf("RPC URL: %s", cfg.Sui.RPCURL) 
	log.Printf("Package ID: %s", cfg.Sui.PackageID)
	log.Printf("Module: %s", cfg.Sui.ModuleName)
	log.Printf("Polling Interval: %ds", cfg.Sui.PollingIntervalSecs)
	log.Printf("Listening for payment events on vhost: %s", cfg.RabbitMQ.VHost)

	// Wait for interrupt signal to gracefully shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down Sui Controller...")
	
	// Create context with timeout for graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	
	// Stop services with timeout
	done := make(chan bool, 1)
	go func() {
		rabbitConsumer.Stop()
		if suiMonitor != nil {
			suiMonitor.Stop()
		}
		if suiClient != nil {
			suiClient.Close()
		}
		done <- true
	}()
	
	select {
	case <-done:
		log.Println("Sui Controller stopped gracefully")
	case <-ctx.Done():
		log.Println("Shutdown timeout reached, forcing exit")
	}
}