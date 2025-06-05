package config

import (
	"fmt"
	"os"
	"strconv"
)

type Config struct {
	RabbitMQ RabbitMQConfig
	Ethereum EthereumConfig
	Wallet   WalletConfig
}

type RabbitMQConfig struct {
	Host     string
	Port     int
	VHost    string
	Username string
	Password string
}

type EthereumConfig struct {
	Network              string
	RPCURL               string
	WebSocketURL         string
	USDCContract         string
	ChainID              int64
	GasLimitBuffer       float64 // 10-15% buffer for gas estimation
	GasPriceBuffer       float64 // Buffer for gas price fluctuations (e.g., 0.10 = 10%)
	AuthorShare          float64 // Author's percentage share (e.g., 0.70 = 70%)
	SystemShare          float64 // System's percentage share (e.g., 0.30 = 30%)
	SystemWalletAddress  string  // Configurable system wallet address
}

type WalletConfig struct {
	Mnemonic           string
	DerivationPath     string // BIP44 path
}

func Load() (*Config, error) {
	cfg := &Config{
		RabbitMQ: RabbitMQConfig{
			Host:     getEnv("RABBITMQ_HOST", "157.245.251.126"),
			Port:     getEnvInt("RABBITMQ_PORT", 5672),
			VHost:    getEnv("RABBITMQ_VHOST", "poet-crypto"),
			Username: getEnv("RABBITMQ_USER", "poet-crypto-controller"),
			Password: getEnv("RABBITMQ_PASSWORD", "CryptoController2024"),
		},
		Ethereum: loadEthereumConfig(),
		Wallet: WalletConfig{
			Mnemonic:           getEnv("HD_WALLET_MNEMONIC", ""), // Required
			DerivationPath:     getEnv("DERIVATION_PATH", "m/44'/60'/0'/0"), // Ethereum BIP44
		},
	}

	// Validate required fields
	if cfg.Wallet.Mnemonic == "" {
		return nil, fmt.Errorf("HD_WALLET_MNEMONIC is required")
	}

	return cfg, nil
}

func loadEthereumConfig() EthereumConfig {
	network := getEnv("ETHEREUM_NETWORK", "sepolia")
	
	var rpcURL, wsURL, usdcContract string
	var chainID int64
	
	switch network {
	case "mainnet":
		rpcURL = getEnv("ETHEREUM_RPC_URL_MAINNET", "https://mainnet.infura.io/v3/92f1dba5c7d24f808041e399567c3fc8")
		wsURL = getEnv("ETHEREUM_WS_URL_MAINNET", "wss://mainnet.infura.io/ws/v3/92f1dba5c7d24f808041e399567c3fc8")
		usdcContract = getEnv("USDC_CONTRACT_ADDRESS_MAINNET", "0xA0b86a33E6411e4d0611Ce5A5D5a4A60c9b8ECC8")
		chainID = getEnvInt64("ETHEREUM_CHAIN_ID_MAINNET", 1)
	case "sepolia":
		rpcURL = getEnv("ETHEREUM_RPC_URL_SEPOLIA", "https://sepolia.infura.io/v3/92f1dba5c7d24f808041e399567c3fc8")
		wsURL = getEnv("ETHEREUM_WS_URL_SEPOLIA", "wss://sepolia.infura.io/ws/v3/92f1dba5c7d24f808041e399567c3fc8")
		usdcContract = getEnv("USDC_CONTRACT_ADDRESS_SEPOLIA", "0x1c7D4B196Cb0C7B01d743Fbc6116a902379C7238")
		chainID = getEnvInt64("ETHEREUM_CHAIN_ID_SEPOLIA", 11155111)
	default:
		// Default to sepolia for safety
		network = "sepolia"
		rpcURL = getEnv("ETHEREUM_RPC_URL_SEPOLIA", "https://sepolia.infura.io/v3/92f1dba5c7d24f808041e399567c3fc8")
		wsURL = getEnv("ETHEREUM_WS_URL_SEPOLIA", "wss://sepolia.infura.io/ws/v3/92f1dba5c7d24f808041e399567c3fc8")
		usdcContract = getEnv("USDC_CONTRACT_ADDRESS_SEPOLIA", "0x1c7D4B196Cb0C7B01d743Fbc6116a902379C7238")
		chainID = getEnvInt64("ETHEREUM_CHAIN_ID_SEPOLIA", 11155111)
	}
	
	return EthereumConfig{
		Network:              network,
		RPCURL:               rpcURL,
		WebSocketURL:         wsURL,
		USDCContract:         usdcContract,
		ChainID:              chainID,
		GasLimitBuffer:       getEnvFloat("GAS_LIMIT_BUFFER", 0.15),
		GasPriceBuffer:       getEnvFloat("GAS_PRICE_BUFFER", 0.10), // 10% buffer by default
		AuthorShare:          getEnvFloat("AUTHOR_SHARE", 0.70),     // 70% to author by default
		SystemShare:          getEnvFloat("SYSTEM_SHARE", 0.30),     // 30% to system by default
		SystemWalletAddress:  getEnv("SYSTEM_WALLET_ADDRESS", "0xc285eB6d9C5A3045C912cBaD91D8b19F75E015fD"),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getEnvInt64(key string, defaultValue int64) int64 {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.ParseInt(value, 10, 64); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getEnvFloat(key string, defaultValue float64) float64 {
	if value := os.Getenv(key); value != "" {
		if floatValue, err := strconv.ParseFloat(value, 64); err == nil {
			return floatValue
		}
	}
	return defaultValue
}