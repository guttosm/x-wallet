// Package dto holds the bodies of the admin API of the wallets.
package dto

import "time"

// BlockWalletRequest is the body of POST /admin/wallets/{id}/block.
type BlockWalletRequest struct {
	// Why the wallet is blocked.
	Reason string `json:"reason" binding:"required,max=500"`
}

// WalletResponse is a wallet.
type WalletResponse struct {
	// The wallet.
	ID string `json:"id"`
	// The onboarding that opened it.
	OnboardingID string `json:"onboarding_id"`
	// Its owner.
	UserID string `json:"user_id"`
	// Its ledger account.
	AccountID string `json:"account_id"`
	// The currency of the account.
	Currency string `json:"currency"`
	// ACTIVE or BLOCKED.
	Status string `json:"status"`
	// Why it is blocked, when it is.
	BlockReason string `json:"block_reason,omitempty"`
	// When it was opened.
	CreatedAt time.Time `json:"created_at"`
	// When it last changed.
	UpdatedAt time.Time `json:"updated_at"`
}
