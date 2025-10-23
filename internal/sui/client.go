package sui

import (
	"context"
	"fmt"
	"strconv"

	"github.com/coming-chat/go-sui/v2/client"
	"github.com/coming-chat/go-sui/v2/sui_types"
	"github.com/coming-chat/go-sui/v2/types"
)

type Client struct {
	rpcClient        *client.Client
	fallbackClient   *client.Client
	packageID        string
	contractConfig   *ContractConfig
	usingFallback    bool
}

type ContractConfig struct {
	PackageID string
	ModuleName string
	FunctionName string
}

type Config struct {
	RPCURL         string
	FallbackRPCURL string
	Network        string
	PackageID      string
	ModuleName     string
	FunctionName   string
	TimeoutSeconds int
}

type PaymentCompleteEvent struct {
	PoemID         uint64 `json:"poem_id"`
	UserAddress    string `json:"user_address"`
	AuthorAddress  string `json:"author_address"`
	SystemAddress  string `json:"system_address"`
	AmountPaid     uint64 `json:"amount_paid"`
	AuthorReceived uint64 `json:"author_received"`
	SystemReceived uint64 `json:"system_received"`
	TxDigest       string `json:"tx_digest"`
	Timestamp      uint64 `json:"timestamp"`
}

func NewClient(config *Config) (*Client, error) {
	if config.RPCURL == "" {
		return nil, fmt.Errorf("RPC URL is required")
	}

	rpcClient, err := client.Dial(config.RPCURL)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Sui RPC: %w", err)
	}

	var fallbackClient *client.Client
	if config.FallbackRPCURL != "" {
		fallbackClient, err = client.Dial(config.FallbackRPCURL)
		if err != nil {
			fmt.Printf("Warning: Failed to connect to fallback RPC: %v\n", err)
		}
	}

	contractConfig := &ContractConfig{
		PackageID:    config.PackageID,
		ModuleName:   config.ModuleName,
		FunctionName: config.FunctionName,
	}

	return &Client{
		rpcClient:      rpcClient,
		fallbackClient: fallbackClient,
		packageID:      config.PackageID,
		contractConfig: contractConfig,
		usingFallback:  false,
	}, nil
}

// GetTransaction retrieves transaction details by digest
func (c *Client) GetTransaction(ctx context.Context, digest string) (*types.SuiTransactionBlockResponse, error) {
	txDigest, err := sui_types.NewDigest(digest)
	if err != nil {
		return nil, fmt.Errorf("invalid transaction digest: %w", err)
	}
	return c.rpcClient.GetTransactionBlock(
		ctx,
		*txDigest,
		types.SuiTransactionBlockResponseOptions{
			ShowInput:    true,
			ShowEffects:  true,
			ShowEvents:   true,
			ShowObjectChanges: true,
			ShowBalanceChanges: true,
		},
	)
}

// GetEvents retrieves events from the smart contract  
func (c *Client) GetEvents(ctx context.Context, eventType string, cursor *types.EventId, limit uint) (*types.EventPage, error) {
	var query types.EventFilter
	
	if eventType != "" {
		moveEventType := fmt.Sprintf("%s::%s::%s", c.packageID, c.contractConfig.ModuleName, eventType)
		query.MoveEventType = &moveEventType
	}

	limitPtr := &limit
	
	// Try primary RPC first
	result, err := c.rpcClient.QueryEvents(ctx, query, cursor, limitPtr, false)
	if err != nil && c.fallbackClient != nil {
		if !c.usingFallback {
			fmt.Printf("Primary RPC failed (%v), trying fallback...\n", err)
		}
		result, err = c.fallbackClient.QueryEvents(ctx, query, cursor, limitPtr, false)
		if err == nil && !c.usingFallback {
			c.usingFallback = true
			fmt.Println("Successfully switched to fallback RPC")
		}
	}
	
	return result, err
}

// ParsePaymentCompleteEvent parses a PaymentComplete event from Sui event data
func (c *Client) ParsePaymentCompleteEvent(event *types.SuiEvent) (*PaymentCompleteEvent, error) {
	if event.Type != fmt.Sprintf("%s::%s::PaymentComplete", c.packageID, c.contractConfig.ModuleName) {
		return nil, fmt.Errorf("invalid event type: %s", event.Type)
	}

	parsedFields, ok := event.ParsedJson.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("failed to parse event JSON")
	}

	// Helper function to safely parse uint64 from interface{}
	parseUint64 := func(field string) (uint64, error) {
		val, exists := parsedFields[field]
		if !exists {
			return 0, fmt.Errorf("field %s not found", field)
		}
		
		switch v := val.(type) {
		case string:
			return strconv.ParseUint(v, 10, 64)
		case float64:
			return uint64(v), nil
		case int64:
			return uint64(v), nil
		default:
			return 0, fmt.Errorf("field %s has invalid type: %T", field, v)
		}
	}

	// Helper function to safely parse string from interface{}
	parseString := func(field string) (string, error) {
		val, exists := parsedFields[field]
		if !exists {
			return "", fmt.Errorf("field %s not found", field)
		}
		
		str, ok := val.(string)
		if !ok {
			return "", fmt.Errorf("field %s is not a string: %T", field, val)
		}
		return str, nil
	}

	poemID, err := parseUint64("poem_id")
	if err != nil {
		return nil, fmt.Errorf("failed to parse poem_id: %w", err)
	}

	userAddress, err := parseString("user_address")
	if err != nil {
		return nil, fmt.Errorf("failed to parse user_address: %w", err)
	}

	authorAddress, err := parseString("author_address")
	if err != nil {
		return nil, fmt.Errorf("failed to parse author_address: %w", err)
	}

	systemAddress, err := parseString("system_address")
	if err != nil {
		return nil, fmt.Errorf("failed to parse system_address: %w", err)
	}

	amountPaid, err := parseUint64("amount_paid")
	if err != nil {
		return nil, fmt.Errorf("failed to parse amount_paid: %w", err)
	}

	authorReceived, err := parseUint64("author_received")
	if err != nil {
		return nil, fmt.Errorf("failed to parse author_received: %w", err)
	}

	systemReceived, err := parseUint64("system_received")
	if err != nil {
		return nil, fmt.Errorf("failed to parse system_received: %w", err)
	}

	// Timestamp is optional - use current time if not present
	timestamp := uint64(0)
	if timestampVal, err := parseUint64("timestamp"); err == nil {
		timestamp = timestampVal
	}

	return &PaymentCompleteEvent{
		PoemID:         poemID,
		UserAddress:    userAddress,
		AuthorAddress:  authorAddress,
		SystemAddress:  systemAddress,
		AmountPaid:     amountPaid,
		AuthorReceived: authorReceived,
		SystemReceived: systemReceived,
		TxDigest:       event.Id.TxDigest.String(),
		Timestamp:      timestamp,
	}, nil
}

// GetRPCClient returns the underlying RPC client for advanced operations
func (c *Client) GetRPCClient() *client.Client {
	return c.rpcClient
}

// Close closes the RPC client connection
func (c *Client) Close() error {
	// The go-sui client doesn't have an explicit close method
	// Connection is handled automatically
	return nil
}