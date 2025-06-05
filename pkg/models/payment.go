package models

import "time"

// PaymentCalculationRequest represents a request to calculate payment amount
type PaymentCalculationRequest struct {
	PaymentID     string  `json:"payment_id"`     // Laravel payment UUID
	PoemPrice     float64 `json:"poem_price"`     // Dynamic poem price from Laravel database
	AuthorAddress string  `json:"author_address"` // Author's Ethereum address for 70% share
	Timestamp     string  `json:"timestamp"`
}

// PaymentCalculationResponse represents the response with calculated payment details
type PaymentCalculationResponse struct {
	WalletAddress string           `json:"wallet_address"`
	TotalAmount   float64          `json:"total_amount"`
	Breakdown     PaymentBreakdown `json:"breakdown"`
	ExpiresAt     time.Time        `json:"expires_at"`
}

// PaymentBreakdown shows the breakdown of the payment calculation
type PaymentBreakdown struct {
	BasePrice     float64 `json:"base_price"`     // Dynamic poem price from database
	NetworkFees   float64 `json:"network_fees"`   // Gas fees for distribution (F1 + F2)
	TotalAmount   float64 `json:"total_amount"`   // BasePrice + NetworkFees
}

// PaymentStatusUpdate represents status updates sent to Laravel
type PaymentStatusUpdate struct {
	PaymentID     string  `json:"payment_id"`
	Status        string  `json:"status"` // pending, partial, completed, expired
	AmountReceived float64 `json:"amount_received"`
	TransactionHash string `json:"transaction_hash,omitempty"`
	Timestamp     time.Time `json:"timestamp"`
}

// PaymentDistributionRequest represents a request to distribute received payment
type PaymentDistributionRequest struct {
	PaymentID        string  `json:"payment_id"`
	FromAddress      string  `json:"from_address"`      // Payment wallet address
	AuthorAddress    string  `json:"author_address"`    // 70% recipient
	SystemAddress    string  `json:"system_address"`    // 30% recipient
	TotalAmount      float64 `json:"total_amount"`      // Total USDC received
	DistributionPlan DistributionPlan `json:"distribution_plan"`
}

// DistributionPlan details how the payment should be split
type DistributionPlan struct {
	AuthorAmount          float64 `json:"author_amount"`            // 70% to author
	SystemAmount          float64 `json:"system_amount"`            // 30% to system
	AuthorGasFee          float64 `json:"author_gas_fee"`           // Gas for author transfer
	SystemGasFee          float64 `json:"system_gas_fee"`           // Gas for system transfer
	AuthorTransferDone    bool    `json:"author_transfer_done"`     // Track if author transfer completed
	SystemTransferDone    bool    `json:"system_transfer_done"`     // Track if system transfer completed
	AuthorTransactionHash string  `json:"author_transaction_hash"`  // Hash of successful author transfer
	SystemTransactionHash string  `json:"system_transaction_hash"`  // Hash of successful system transfer
}

// PaymentCancellation represents a payment cancellation request from Laravel
type PaymentCancellation struct {
	PaymentID     string `json:"payment_id"`
	WalletAddress string `json:"wallet_address"`
	CancelledAt   string `json:"cancelled_at"`
}