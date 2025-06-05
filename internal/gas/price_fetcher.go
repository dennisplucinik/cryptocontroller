package gas

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"strconv"
	"time"
)

// GasPriceFetcher provides reliable gas price data from multiple sources
type GasPriceFetcher struct {
	httpClient *http.Client
	network    string
}

// GasPriceData represents gas price recommendations
type GasPriceData struct {
	Slow     *big.Int `json:"slow"`     // Slow confirmation (5+ minutes)
	Standard *big.Int `json:"standard"` // Standard confirmation (1-3 minutes)
	Fast     *big.Int `json:"fast"`     // Fast confirmation (< 1 minute)
	Source   string   `json:"source"`   // Which API provided this data
	Timestamp time.Time `json:"timestamp"`
}

// EtherscanResponse represents response from Etherscan gas API
type EtherscanResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	Result  struct {
		SafeGasPrice    string `json:"SafeGasPrice"`
		StandardGasPrice string `json:"ProposeGasPrice"`
		FastGasPrice    string `json:"FastGasPrice"`
		SuggestBaseFee  string `json:"suggestBaseFee"`
	} `json:"result"`
}

// BlocknativeResponse represents response from Blocknative gas API
type BlocknativeResponse struct {
	System             string `json:"system"`
	Network            string `json:"network"`
	Unit               string `json:"unit"`
	CurrentBlockNumber int64  `json:"currentBlockNumber"`
	BlockPrices        []struct {
		BlockNumber      int64 `json:"blockNumber"`
		BaseFeePerGas    float64 `json:"baseFeePerGas"`
		EstimatedPrices  []struct {
			Confidence             int     `json:"confidence"`
			Price                  float64 `json:"price"`
			MaxPriorityFeePerGas   float64 `json:"maxPriorityFeePerGas"`
			MaxFeePerGas           float64 `json:"maxFeePerGas"`
		} `json:"estimatedPrices"`
	} `json:"blockPrices"`
}

func NewGasPriceFetcher(network string) *GasPriceFetcher {
	return &GasPriceFetcher{
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		network: network,
	}
}

// GetGasPrice fetches gas price from multiple sources with fallback
func (g *GasPriceFetcher) GetGasPrice(priority string) (*GasPriceData, error) {
	// Only fetch for mainnet - use fallback for testnets
	if g.network != "mainnet" {
		return g.getTestnetGasPrice(), nil
	}
	
	// Try multiple sources in order of reliability
	sources := []func() (*GasPriceData, error){
		g.fetchFromBlocknative,
		g.fetchFromEtherscan,
	}
	
	for _, fetchFunc := range sources {
		if gasData, err := fetchFunc(); err == nil {
			log.Printf("Gas price fetched successfully from %s", gasData.Source)
			log.Printf("Current gas prices - Slow: %s Gwei, Standard: %s Gwei, Fast: %s Gwei", 
				weiToGwei(gasData.Slow), weiToGwei(gasData.Standard), weiToGwei(gasData.Fast))
			return gasData, nil
		} else {
			log.Printf("Failed to fetch gas price from source: %v", err)
		}
	}
	
	// All sources failed - use conservative fallback
	log.Printf("All gas price sources failed, using conservative fallback")
	return g.getConservativeFallback(), nil
}

// fetchFromBlocknative fetches gas price from Blocknative API
func (g *GasPriceFetcher) fetchFromBlocknative() (*GasPriceData, error) {
	url := "https://api.blocknative.com/gasprices/blockprices"
	
	resp, err := g.httpClient.Get(url)
	if err != nil {
		return nil, fmt.Errorf("Blocknative API request failed: %w", err)
	}
	defer resp.Body.Close()
	
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("Blocknative API returned status %d", resp.StatusCode)
	}
	
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read Blocknative response: %w", err)
	}
	
	var blocknativeResp BlocknativeResponse
	if err := json.Unmarshal(body, &blocknativeResp); err != nil {
		return nil, fmt.Errorf("failed to parse Blocknative response: %w", err)
	}
	
	if len(blocknativeResp.BlockPrices) == 0 || len(blocknativeResp.BlockPrices[0].EstimatedPrices) == 0 {
		return nil, fmt.Errorf("no block prices available from Blocknative")
	}
	
	// Get prices from confidence levels: 70% (slow), 90% (standard), 99% (fast)
	prices := blocknativeResp.BlockPrices[0].EstimatedPrices
	
	// Find prices by confidence level
	var slow, standard, fast float64
	for _, price := range prices {
		switch price.Confidence {
		case 70:
			slow = price.Price
		case 90:
			standard = price.Price
		case 99:
			fast = price.Price
		}
	}
	
	// Fallback if specific confidence levels not found
	if slow == 0 && len(prices) > 0 {
		slow = prices[len(prices)-1].Price // Lowest confidence
	}
	if standard == 0 && len(prices) > 1 {
		standard = prices[len(prices)/2].Price // Middle confidence
	}
	if fast == 0 && len(prices) > 0 {
		fast = prices[0].Price // Highest confidence
	}
	
	return &GasPriceData{
		Slow:      gweiFloatToWei(slow),
		Standard:  gweiFloatToWei(standard),
		Fast:      gweiFloatToWei(fast),
		Source:    "Blocknative",
		Timestamp: time.Now(),
	}, nil
}

// fetchFromEtherscan fetches gas price from Etherscan API
func (g *GasPriceFetcher) fetchFromEtherscan() (*GasPriceData, error) {
	url := "https://api.etherscan.io/api?module=gastracker&action=gasoracle"
	
	resp, err := g.httpClient.Get(url)
	if err != nil {
		return nil, fmt.Errorf("Etherscan API request failed: %w", err)
	}
	defer resp.Body.Close()
	
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("Etherscan API returned status %d", resp.StatusCode)
	}
	
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read Etherscan response: %w", err)
	}
	
	var etherscanResp EtherscanResponse
	if err := json.Unmarshal(body, &etherscanResp); err != nil {
		return nil, fmt.Errorf("failed to parse Etherscan response: %w", err)
	}
	
	if etherscanResp.Status != "1" {
		return nil, fmt.Errorf("Etherscan API error: %s", etherscanResp.Message)
	}
	
	// Parse gas prices (Etherscan returns in Gwei as strings)
	slow, err := gweiStringToWei(etherscanResp.Result.SafeGasPrice)
	if err != nil {
		return nil, fmt.Errorf("invalid safe gas price from Etherscan: %w", err)
	}
	
	standard, err := gweiStringToWei(etherscanResp.Result.StandardGasPrice)
	if err != nil {
		return nil, fmt.Errorf("invalid standard gas price from Etherscan: %w", err)
	}
	
	fast, err := gweiStringToWei(etherscanResp.Result.FastGasPrice)
	if err != nil {
		return nil, fmt.Errorf("invalid fast gas price from Etherscan: %w", err)
	}
	
	return &GasPriceData{
		Slow:      slow,
		Standard:  standard,
		Fast:      fast,
		Source:    "Etherscan",
		Timestamp: time.Now(),
	}, nil
}


// getTestnetGasPrice returns reasonable gas prices for testnets
func (g *GasPriceFetcher) getTestnetGasPrice() *GasPriceData {
	// Testnet gas prices (in wei)
	slow := big.NewInt(1000000000)     // 1 Gwei
	standard := big.NewInt(2000000000) // 2 Gwei  
	fast := big.NewInt(5000000000)     // 5 Gwei
	
	return &GasPriceData{
		Slow:      slow,
		Standard:  standard,
		Fast:      fast,
		Source:    "testnet_fallback",
		Timestamp: time.Now(),
	}
}

// getConservativeFallback returns conservative gas prices when all APIs fail
func (g *GasPriceFetcher) getConservativeFallback() *GasPriceData {
	// Conservative mainnet gas prices (in wei)
	slow := big.NewInt(20000000000)    // 20 Gwei
	standard := big.NewInt(30000000000) // 30 Gwei
	fast := big.NewInt(50000000000)    // 50 Gwei
	
	return &GasPriceData{
		Slow:      slow,
		Standard:  standard,
		Fast:      fast,
		Source:    "conservative_fallback",
		Timestamp: time.Now(),
	}
}

// Helper functions for gas price conversions

func gweiStringToWei(gweiStr string) (*big.Int, error) {
	gweiFloat, err := strconv.ParseFloat(gweiStr, 64)
	if err != nil {
		return nil, err
	}
	
	// Convert Gwei to Wei (multiply by 10^9)
	weiFloat := gweiFloat * 1e9
	wei := big.NewInt(int64(weiFloat))
	
	return wei, nil
}

func gweiFloatToWei(gweiFloat float64) *big.Int {
	// Convert Gwei (float) to Wei (multiply by 10^9)
	weiFloat := gweiFloat * 1e9
	wei := big.NewInt(int64(weiFloat))
	return wei
}

func weiToGwei(wei *big.Int) string {
	gwei := new(big.Float).SetInt(wei)
	gwei.Quo(gwei, big.NewFloat(1e9))
	return gwei.Text('f', 2)
}

// GetRecommendedGasPrice returns gas price based on priority level
func (g *GasPriceFetcher) GetRecommendedGasPrice(priority string) (*big.Int, error) {
	gasData, err := g.GetGasPrice(priority)
	if err != nil {
		return nil, err
	}
	
	switch priority {
	case "slow":
		return gasData.Slow, nil
	case "standard":
		return gasData.Standard, nil
	case "fast":
		return gasData.Fast, nil
	default:
		// Default to standard
		return gasData.Standard, nil
	}
}