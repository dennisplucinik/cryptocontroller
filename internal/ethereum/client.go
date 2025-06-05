package ethereum

import (
	"context"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/poet-crypto/cryptocontroller/internal/config"
)

type Client struct {
	cfg        config.EthereumConfig
	rpcClient  *ethclient.Client
	wsClient   *ethclient.Client
}

func NewClient(cfg config.EthereumConfig) (*Client, error) {
	// Connect to RPC endpoint
	rpcClient, err := ethclient.Dial(cfg.RPCURL)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Ethereum RPC: %w", err)
	}

	// Connect to WebSocket endpoint (for real-time monitoring)
	wsClient, err := ethclient.Dial(cfg.WebSocketURL)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Ethereum WebSocket: %w", err)
	}

	client := &Client{
		cfg:       cfg,
		rpcClient: rpcClient,
		wsClient:  wsClient,
	}

	// Test connections
	if err := client.testConnection(); err != nil {
		return nil, fmt.Errorf("failed to test Ethereum connection: %w", err)
	}

	return client, nil
}

func (c *Client) testConnection() error {
	ctx := context.Background()

	// Test RPC connection by getting latest block number
	blockNumber, err := c.rpcClient.BlockNumber(ctx)
	if err != nil {
		return fmt.Errorf("failed to get block number via RPC: %w", err)
	}

	// Test WebSocket connection
	wsBlockNumber, err := c.wsClient.BlockNumber(ctx)
	if err != nil {
		return fmt.Errorf("failed to get block number via WebSocket: %w", err)
	}

	fmt.Printf("Ethereum connection successful - RPC block: %d, WS block: %d\n", blockNumber, wsBlockNumber)
	return nil
}

func (c *Client) GetRPCClient() *ethclient.Client {
	return c.rpcClient
}

func (c *Client) GetGasPrice() (uint64, error) {
	ctx := context.Background()
	
	gasPrice, err := c.rpcClient.SuggestGasPrice(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to get gas price: %w", err)
	}

	return gasPrice.Uint64(), nil
}

func (c *Client) GetBalance(address string) (*big.Int, error) {
	ctx := context.Background()
	
	// For USDC balance, we'd need to call the contract
	// For now, return ETH balance
	account := common.HexToAddress(address)
	balance, err := c.rpcClient.BalanceAt(ctx, account, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to get balance: %w", err)
	}

	return balance, nil
}

func (c *Client) GetChainID() (*big.Int, error) {
	ctx := context.Background()
	
	chainID, err := c.rpcClient.ChainID(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get chain ID: %w", err)
	}

	return chainID, nil
}

func (c *Client) EstimateGas(to string, data []byte) (uint64, error) {
	ctx := context.Background()
	
	// Create a call message for gas estimation
	toAddr := common.HexToAddress(to)
	callMsg := ethereum.CallMsg{
		To:   &toAddr,
		Data: data,
	}

	gasLimit, err := c.rpcClient.EstimateGas(ctx, callMsg)
	if err != nil {
		return 0, fmt.Errorf("failed to estimate gas: %w", err)
	}

	// Apply buffer
	bufferedGas := float64(gasLimit) * (1 + c.cfg.GasLimitBuffer)
	
	return uint64(bufferedGas), nil
}

func (c *Client) Close() {
	if c.rpcClient != nil {
		c.rpcClient.Close()
	}
	if c.wsClient != nil {
		c.wsClient.Close()
	}
}