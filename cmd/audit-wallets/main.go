package main

import (
	"context"
	"fmt"
	"log"
	"math/big"
	"os"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/poet-crypto/cryptocontroller/internal/config"
)

func main() {
	fmt.Println("Wallet Balance Audit Tool")
	fmt.Println("========================")

	if len(os.Args) < 2 {
		fmt.Println("Usage: go run audit-wallets/main.go <wallet_addresses_file>")
		fmt.Println("Create a file with one wallet address per line")
		os.Exit(1)
	}

	// Load configuration
	cfg, err := config.LoadConfig()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	// Connect to Ethereum
	client, err := ethclient.Dial(cfg.Ethereum.RPCURL)
	if err != nil {
		log.Fatalf("Failed to connect to Ethereum: %v", err)
	}
	defer client.Close()

	// Read wallet addresses from file
	addressFile := os.Args[1]
	addresses, err := readAddressesFromFile(addressFile)
	if err != nil {
		log.Fatalf("Failed to read addresses: %v", err)
	}

	fmt.Printf("Checking %d wallet addresses...\n\n", len(addresses))

	totalETH := big.NewInt(0)
	walletsWithETH := 0

	for i, address := range addresses {
		fmt.Printf("Checking wallet %d/%d: %s\n", i+1, len(addresses), address)
		
		// Get ETH balance
		ethBalance, err := getETHBalance(client, address)
		if err != nil {
			fmt.Printf("  ERROR: Failed to get ETH balance: %v\n", err)
			continue
		}

		// Get USDC balance
		usdcBalance, err := getUSDCBalance(client, address, cfg.Ethereum.USDCContract)
		if err != nil {
			fmt.Printf("  ERROR: Failed to get USDC balance: %v\n", err)
		}

		// Convert ETH balance to float for display
		ethFloat := new(big.Float).SetInt(ethBalance)
		ethFloat.Quo(ethFloat, big.NewFloat(1e18))
		ethFloatVal, _ := ethFloat.Float64()

		fmt.Printf("  ETH Balance: %.8f ETH\n", ethFloatVal)
		if err == nil {
			fmt.Printf("  USDC Balance: %.6f USDC\n", usdcBalance)
		}

		if ethBalance.Cmp(big.NewInt(0)) > 0 {
			walletsWithETH++
			totalETH.Add(totalETH, ethBalance)
		}

		fmt.Println()
	}

	// Summary
	fmt.Println("AUDIT SUMMARY")
	fmt.Println("=============")
	fmt.Printf("Total wallets checked: %d\n", len(addresses))
	fmt.Printf("Wallets with ETH balance: %d\n", walletsWithETH)
	
	totalETHFloat := new(big.Float).SetInt(totalETH)
	totalETHFloat.Quo(totalETHFloat, big.NewFloat(1e18))
	totalETHVal, _ := totalETHFloat.Float64()
	fmt.Printf("Total ETH across all wallets: %.8f ETH\n", totalETHVal)
}

func readAddressesFromFile(filename string) ([]string, error) {
	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}

	lines := strings.Split(string(data), "\n")
	var addresses []string
	
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line != "" && common.IsHexAddress(line) {
			addresses = append(addresses, line)
		}
	}

	return addresses, nil
}

func getETHBalance(client *ethclient.Client, address string) (*big.Int, error) {
	account := common.HexToAddress(address)
	balance, err := client.BalanceAt(context.Background(), account, nil)
	if err != nil {
		return nil, err
	}
	return balance, nil
}

func getUSDCBalance(client *ethclient.Client, address string, usdcContract string) (float64, error) {
	// This would require implementing USDC contract call
	// For now, return 0 as placeholder
	return 0.0, nil
}