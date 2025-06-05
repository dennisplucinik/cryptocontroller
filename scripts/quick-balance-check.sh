#!/bin/bash

# Quick Balance Check Script
# Usage: ./quick-balance-check.sh [wallet_address]

if [ $# -eq 0 ]; then
    echo "Usage: $0 <wallet_address>"
    echo "Example: $0 0xc05fCb8bd6296C660c763F518fB6382e268F39F0"
    exit 1
fi

WALLET_ADDRESS=$1
INFURA_URL="https://mainnet.infura.io/v3/YOUR_PROJECT_ID"  # Replace with actual Infura URL
USDC_CONTRACT="0xA0b86a33E6411f3e42aea24D3c7Dd5e5BC01c94e"  # USDC contract address

echo "Checking balances for wallet: $WALLET_ADDRESS"
echo "============================================="

# Check ETH balance using curl and Infura
echo "ETH Balance:"
curl -s -X POST \
  -H "Content-Type: application/json" \
  -d "{\"jsonrpc\":\"2.0\",\"method\":\"eth_getBalance\",\"params\":[\"$WALLET_ADDRESS\",\"latest\"],\"id\":1}" \
  $INFURA_URL | jq -r '.result' | {
    read hex_balance
    echo "Raw hex: $hex_balance"
    # Convert hex to decimal and then to ETH
    decimal_balance=$(echo "ibase=16; $(echo $hex_balance | sed 's/0x//' | tr 'a-f' 'A-F')" | bc)
    echo "Decimal wei: $decimal_balance"
    echo "scale=18; $decimal_balance / 1000000000000000000" | bc
    echo " ETH"
}

echo ""
echo "USDC Balance:"
echo "(USDC balance checking requires contract call - implement in Go audit tool)"

echo ""
echo "To check all wallets at once:"
echo "1. Extract addresses: php scripts/extract-wallet-addresses.php > wallet_addresses.txt"
echo "2. Run audit: go run cmd/audit-wallets/main.go wallet_addresses.txt"