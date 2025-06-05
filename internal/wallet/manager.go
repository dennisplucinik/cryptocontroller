package wallet

import (
	"crypto/ecdsa"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/poet-crypto/cryptocontroller/internal/config"
	"github.com/tyler-smith/go-bip39"
	"github.com/btcsuite/btcd/btcutil/hdkeychain"
	"github.com/btcsuite/btcd/chaincfg"
)

type Manager struct {
	cfg           config.WalletConfig
	masterKey     *hdkeychain.ExtendedKey
	addressIndex  uint32
	generatedKeys map[string]*ecdsa.PrivateKey // address -> private key
	mutex         sync.RWMutex
}

type GeneratedWallet struct {
	Address    common.Address
	PrivateKey *ecdsa.PrivateKey
	Index      uint32
}

func NewManager(cfg config.WalletConfig) (*Manager, error) {
	// Validate mnemonic
	if !bip39.IsMnemonicValid(cfg.Mnemonic) {
		// Generate new mnemonic if not provided or invalid
		if cfg.Mnemonic == "" {
			entropy, err := bip39.NewEntropy(256) // 24 words
			if err != nil {
				return nil, fmt.Errorf("failed to generate entropy: %w", err)
			}
			cfg.Mnemonic, err = bip39.NewMnemonic(entropy)
			if err != nil {
				return nil, fmt.Errorf("failed to generate mnemonic: %w", err)
			}
			fmt.Printf("Generated new mnemonic: %s\n", cfg.Mnemonic)
		} else {
			return nil, fmt.Errorf("invalid mnemonic provided")
		}
	}

	// Generate seed from mnemonic
	seed := bip39.NewSeed(cfg.Mnemonic, "")

	// Create master key
	masterKey, err := hdkeychain.NewMaster(seed, &chaincfg.MainNetParams)
	if err != nil {
		return nil, fmt.Errorf("failed to create master key: %w", err)
	}

	// Load last used address index from file
	addressIndex := loadAddressIndex()

	return &Manager{
		cfg:           cfg,
		masterKey:     masterKey,
		addressIndex:  addressIndex,
		generatedKeys: make(map[string]*ecdsa.PrivateKey),
	}, nil
}

func (m *Manager) GeneratePaymentAddress() (*GeneratedWallet, error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	// Generate unique index using current timestamp + random offset to avoid collisions
	// This ensures we don't regenerate the same addresses even after restarts
	currentIndex := uint32(time.Now().Unix()) + uint32(rand.Intn(1000))

	// Derive key using BIP44 path: m/44'/60'/0'/0/{index}
	// 44' = BIP44, 60' = Ethereum, 0' = Account 0, 0 = External chain
	path := []uint32{
		hdkeychain.HardenedKeyStart + 44, // 44'
		hdkeychain.HardenedKeyStart + 60, // 60' (Ethereum)
		hdkeychain.HardenedKeyStart + 0,  // 0'
		0,                                // 0 (external chain)
		currentIndex,                     // unique timestamp-based index
	}

	// Derive the key
	key := m.masterKey
	for _, pathElement := range path {
		var err error
		key, err = key.Derive(pathElement)
		if err != nil {
			return nil, fmt.Errorf("failed to derive key at path element %d: %w", pathElement, err)
		}
	}

	// Get private key
	privateKeyECDSA, err := key.ECPrivKey()
	if err != nil {
		return nil, fmt.Errorf("failed to get private key: %w", err)
	}

	// Convert to go-ethereum format
	privateKey := privateKeyECDSA.ToECDSA()

	// Get public key and address
	publicKey := privateKey.Public()
	publicKeyECDSA, ok := publicKey.(*ecdsa.PublicKey)
	if !ok {
		return nil, fmt.Errorf("failed to cast public key to ECDSA")
	}

	address := crypto.PubkeyToAddress(*publicKeyECDSA)

	// Store the key
	m.generatedKeys[address.Hex()] = privateKey

	wallet := &GeneratedWallet{
		Address:    address,
		PrivateKey: privateKey,
		Index:      currentIndex,
	}

	// Note: We don't increment addressIndex anymore since we use timestamp-based indices

	return wallet, nil
}

func (m *Manager) GetPrivateKey(address common.Address) (*ecdsa.PrivateKey, error) {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	if key, exists := m.generatedKeys[address.Hex()]; exists {
		return key, nil
	}

	// Try to derive the key by searching through indices
	// This is needed for payment wallets that were generated before restart
	targetAddress := address.Hex()
	
	// Try system wallet first (index 0)
	systemKey, err := m.deriveKeyAtIndex(0)
	if err == nil {
		publicKey := systemKey.Public()
		if publicKeyECDSA, ok := publicKey.(*ecdsa.PublicKey); ok {
			if crypto.PubkeyToAddress(*publicKeyECDSA).Hex() == targetAddress {
				m.generatedKeys[targetAddress] = systemKey
				return systemKey, nil
			}
		}
	}
	
	// For payment wallets, we need to search through possible indices
	// Since we use timestamp-based indices, this is complex
	// Let's try a reasonable range around current time
	currentTime := uint32(time.Now().Unix())
	
	// Search around current time (backwards and forwards) to handle timestamp + random generation
	// Since generation uses timestamp + rand(0-999), we need to search in both directions
	searchRange := uint32(172800) // 48 hours in seconds
	
	for i := uint32(0); i < searchRange; i++ {
		// Test both backwards and forwards from current time
		testIndices := []uint32{
			currentTime - i, // Backwards (past)
			currentTime + i, // Forwards (future, accounts for random offset)
		}
		
		for _, testIndex := range testIndices {
			if testIndex == 0 {
				continue // Skip system wallet index
			}
			
			key, err := m.deriveKeyAtIndex(testIndex)
			if err != nil {
				continue
			}
			
			publicKey := key.Public()
			publicKeyECDSA, ok := publicKey.(*ecdsa.PublicKey)
			if !ok {
				continue
			}
			
			if crypto.PubkeyToAddress(*publicKeyECDSA).Hex() == targetAddress {
				// Found it! Cache it and return
				fmt.Printf("Found payment wallet key at index %d (offset: %d from current time)\n", testIndex, int64(testIndex)-int64(currentTime))
				m.generatedKeys[targetAddress] = key
				return key, nil
			}
		}
	}

	return nil, fmt.Errorf("private key not found for address %s", address.Hex())
}

func (m *Manager) GetSystemWalletAddress() common.Address {
	systemWallet, err := m.GetSystemWallet()
	if err != nil {
		return common.Address{} // Return zero address on error
	}
	return systemWallet.Address
}

func (m *Manager) GetMnemonic() string {
	return m.cfg.Mnemonic
}

// GetStats returns wallet statistics
func (m *Manager) GetStats() map[string]interface{} {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	systemWallet, _ := m.GetSystemWallet()
	systemAddr := ""
	if systemWallet != nil {
		systemAddr = systemWallet.Address.Hex()
	}

	return map[string]interface{}{
		"generated_addresses": len(m.generatedKeys),
		"current_index":       m.addressIndex,
		"system_wallet":       systemAddr,
	}
}

// loadAddressIndex loads the last used address index from file
func loadAddressIndex() uint32 {
	indexFile := getIndexFilePath()
	
	data, err := os.ReadFile(indexFile)
	if err != nil {
		// File doesn't exist or can't be read, start from 0
		return 0
	}
	
	indexStr := strings.TrimSpace(string(data))
	index, err := strconv.ParseUint(indexStr, 10, 32)
	if err != nil {
		// Invalid content, start from 0
		return 0
	}
	
	return uint32(index)
}

// saveAddressIndex saves the current address index to file
func saveAddressIndex(index uint32) {
	indexFile := getIndexFilePath()
	
	// Ensure directory exists
	dir := filepath.Dir(indexFile)
	os.MkdirAll(dir, 0755)
	
	// Write index to file
	indexStr := strconv.FormatUint(uint64(index), 10)
	os.WriteFile(indexFile, []byte(indexStr), 0644)
}

// GetSystemWallet returns the system wallet (index 0) for centralized gas payments
func (m *Manager) GetSystemWallet() (*GeneratedWallet, error) {
	m.mutex.RLock()
	defer m.mutex.RUnlock()
	
	// System wallet is always at index 0
	systemKey, err := m.deriveKeyAtIndex(0)
	if err != nil {
		return nil, fmt.Errorf("failed to derive system wallet: %w", err)
	}
	
	publicKey := systemKey.Public()
	publicKeyECDSA, ok := publicKey.(*ecdsa.PublicKey)
	if !ok {
		return nil, fmt.Errorf("error casting public key to ECDSA")
	}
	
	address := crypto.PubkeyToAddress(*publicKeyECDSA)
	
	return &GeneratedWallet{
		Address:    address,
		PrivateKey: systemKey,
		Index:      0,
	}, nil
}

// deriveKeyAtIndex derives a private key at specific index
func (m *Manager) deriveKeyAtIndex(index uint32) (*ecdsa.PrivateKey, error) {
	// Derive key using BIP44 path: m/44'/60'/0'/0/{index}
	path := []uint32{
		hdkeychain.HardenedKeyStart + 44, // 44'
		hdkeychain.HardenedKeyStart + 60, // 60' (Ethereum)
		hdkeychain.HardenedKeyStart + 0,  // 0'
		0,                                // 0 (external chain)
		index,                            // specific index
	}

	// Derive the key
	key := m.masterKey
	for _, pathElement := range path {
		var err error
		key, err = key.Derive(pathElement)
		if err != nil {
			return nil, fmt.Errorf("failed to derive key at path element %d: %w", pathElement, err)
		}
	}

	// Get private key
	privateKeyECDSA, err := key.ECPrivKey()
	if err != nil {
		return nil, fmt.Errorf("failed to get private key: %w", err)
	}

	// Convert to go-ethereum format
	return privateKeyECDSA.ToECDSA(), nil
}

// getIndexFilePath returns the path to the address index file
func getIndexFilePath() string {
	return filepath.Join("data", "wallet_index.txt")
}