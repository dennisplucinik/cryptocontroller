package config

import (
	"fmt"
	"os"
	"strconv"
)

type Config struct {
	RabbitMQ RabbitMQConfig
	Sui      SuiConfig
}

type RabbitMQConfig struct {
	Host     string
	Port     int
	VHost    string
	Username string
	Password string
}

type SuiConfig struct {
	Network             string
	RPCURL              string
	FallbackRPCURL      string
	PackageID           string
	ModuleName          string
	FunctionName        string
	SystemAddress       string
	PollingIntervalSecs int
	TimeoutSecs         int
}

func Load() (*Config, error) {
	rabbitMQConfig, err := loadRabbitMQConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to load RabbitMQ config: %w", err)
	}

	suiConfig, err := loadSuiConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to load Sui config: %w", err)
	}

	cfg := &Config{
		RabbitMQ: rabbitMQConfig,
		Sui:      suiConfig,
	}

	return cfg, nil
}

func loadRabbitMQConfig() (RabbitMQConfig, error) {
	host := getRequiredEnv("RABBITMQ_HOST")
	if host == "" {
		return RabbitMQConfig{}, fmt.Errorf("RABBITMQ_HOST is required")
	}

	port, err := getRequiredEnvInt("RABBITMQ_PORT")
	if err != nil {
		return RabbitMQConfig{}, fmt.Errorf("RABBITMQ_PORT is required and must be a valid integer")
	}

	vhost := getRequiredEnv("RABBITMQ_VHOST")
	if vhost == "" {
		return RabbitMQConfig{}, fmt.Errorf("RABBITMQ_VHOST is required")
	}

	username := getRequiredEnv("RABBITMQ_USER")
	if username == "" {
		return RabbitMQConfig{}, fmt.Errorf("RABBITMQ_USER is required")
	}

	password := getRequiredEnv("RABBITMQ_PASSWORD")
	if password == "" {
		return RabbitMQConfig{}, fmt.Errorf("RABBITMQ_PASSWORD is required")
	}

	return RabbitMQConfig{
		Host:     host,
		Port:     port,
		VHost:    vhost,
		Username: username,
		Password: password,
	}, nil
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

func loadSuiConfig() (SuiConfig, error) {
	network := getRequiredEnv("SUI_NETWORK")
	if network == "" {
		return SuiConfig{}, fmt.Errorf("SUI_NETWORK is required")
	}

	rpcURL := getRequiredEnv("SUI_RPC_URL")
	if rpcURL == "" {
		return SuiConfig{}, fmt.Errorf("SUI_RPC_URL is required")
	}

	fallbackRPCURL := os.Getenv("SUI_RPC_FALLBACK_URL")

	packageID := getRequiredEnv("SUI_PACKAGE_ID")
	if packageID == "" {
		return SuiConfig{}, fmt.Errorf("SUI_PACKAGE_ID is required")
	}

	moduleName := getRequiredEnv("SUI_MODULE_NAME")
	if moduleName == "" {
		return SuiConfig{}, fmt.Errorf("SUI_MODULE_NAME is required")
	}

	functionName := getRequiredEnv("SUI_FUNCTION_NAME")
	if functionName == "" {
		return SuiConfig{}, fmt.Errorf("SUI_FUNCTION_NAME is required")
	}

	systemAddress := getRequiredEnv("SUI_SYSTEM_ADDRESS")
	if systemAddress == "" {
		return SuiConfig{}, fmt.Errorf("SUI_SYSTEM_ADDRESS is required")
	}

	pollingInterval, err := getRequiredEnvInt("SUI_POLLING_INTERVAL")
	if err != nil {
		return SuiConfig{}, fmt.Errorf("SUI_POLLING_INTERVAL is required and must be a valid integer")
	}

	timeout, err := getRequiredEnvInt("SUI_TIMEOUT")
	if err != nil {
		return SuiConfig{}, fmt.Errorf("SUI_TIMEOUT is required and must be a valid integer")
	}

	return SuiConfig{
		Network:             network,
		RPCURL:              rpcURL,
		FallbackRPCURL:      fallbackRPCURL,
		PackageID:           packageID,
		ModuleName:          moduleName,
		FunctionName:        functionName,
		SystemAddress:       systemAddress,
		PollingIntervalSecs: pollingInterval,
		TimeoutSecs:         timeout,
	}, nil
}

func getRequiredEnv(key string) string {
	return os.Getenv(key)
}

func getRequiredEnvInt(key string) (int, error) {
	value := os.Getenv(key)
	if value == "" {
		return 0, fmt.Errorf("environment variable %s is required", key)
	}
	intValue, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("environment variable %s must be a valid integer: %w", key, err)
	}
	return intValue, nil
}

func getEnvFloat(key string, defaultValue float64) float64 {
	if value := os.Getenv(key); value != "" {
		if floatValue, err := strconv.ParseFloat(value, 64); err == nil {
			return floatValue
		}
	}
	return defaultValue
}