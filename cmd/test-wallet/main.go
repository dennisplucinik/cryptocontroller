package main

import (
	"log"

	"github.com/poet-crypto/cryptocontroller/internal/config"
	"github.com/poet-crypto/cryptocontroller/internal/wallet"
)

func main() {
	log.Println("Testing HD Wallet generation...")

	// Test configuration
	cfg := config.WalletConfig{
		Mnemonic:           "", // Will generate new one
		DerivationPath:     "m/44'/60'/0'/0",
	}

	// Create wallet manager
	walletManager, err := wallet.NewManager(cfg)
	if err != nil {
		log.Fatalf("Failed to create wallet manager: %v", err)
	}

	log.Printf("Wallet manager initialized successfully")
	log.Printf("Mnemonic: %s", walletManager.GetMnemonic())
	log.Printf("System wallet: %s", walletManager.GetSystemWalletAddress().Hex())

	// Generate a few test addresses
	for i := 0; i < 3; i++ {
		wallet, err := walletManager.GeneratePaymentAddress()
		if err != nil {
			log.Fatalf("Failed to generate address %d: %v", i, err)
		}

		log.Printf("Generated address %d: %s (index: %d)", i+1, wallet.Address.Hex(), wallet.Index)
	}

	// Show stats
	stats := walletManager.GetStats()
	log.Printf("Wallet stats: %+v", stats)
}