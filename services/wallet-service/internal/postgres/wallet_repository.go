// Package postgres stores the wallets in PostgreSQL.
package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/guttosm/x-wallet/services/wallet-service/internal/entity"
	"github.com/jackc/pgx/v5"
)

const selectWallet = `
SELECT id::TEXT, onboarding_id::TEXT, user_id, account_id, currency, status, block_reason, version, created_at, updated_at
FROM wallets`

// ErrStale is returned when the wallet changed since it was read.
var ErrStale = errors.New("wallet changed concurrently")

// WalletRepository stores the wallets.
type WalletRepository struct{}

// NewWalletRepository creates a new instance of WalletRepository.
//
// It returns the repository. It reads and writes in the transaction it is given.
func NewWalletRepository() *WalletRepository {
	return &WalletRepository{}
}

// FindByOnboarding reads the wallet an onboarding opened, or returns nil if it opened none.
func (r *WalletRepository) FindByOnboarding(ctx context.Context, tx pgx.Tx, onboardingID string) (*entity.Wallet, error) {
	return r.find(ctx, tx, selectWallet+" WHERE onboarding_id = $1", onboardingID)
}

// FindForUpdate reads a wallet and locks it, or returns nil if there is none.
func (r *WalletRepository) FindForUpdate(ctx context.Context, tx pgx.Tx, id string) (*entity.Wallet, error) {
	return r.find(ctx, tx, selectWallet+" WHERE id = $1 FOR UPDATE", id)
}

// FindByID reads a wallet, or returns nil if there is none.
func (r *WalletRepository) FindByID(ctx context.Context, tx pgx.Tx, id string) (*entity.Wallet, error) {
	return r.find(ctx, tx, selectWallet+" WHERE id = $1", id)
}

func (r *WalletRepository) find(ctx context.Context, tx pgx.Tx, statement, arg string) (*entity.Wallet, error) {
	var (
		wallet entity.Wallet
		status string
	)

	err := tx.QueryRow(ctx, statement, arg).Scan(&wallet.ID, &wallet.OnboardingID, &wallet.UserID, &wallet.AccountID,
		&wallet.Currency, &status, &wallet.BlockReason, &wallet.Version, &wallet.CreatedAt, &wallet.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read wallet: %w", err)
	}

	wallet.Status = entity.Status(status)
	wallet.CreatedAt, wallet.UpdatedAt = wallet.CreatedAt.UTC(), wallet.UpdatedAt.UTC()

	return &wallet, nil
}

// Create stores a new wallet.
func (r *WalletRepository) Create(ctx context.Context, tx pgx.Tx, wallet *entity.Wallet) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO wallets (id, onboarding_id, user_id, account_id, currency, status, block_reason, version, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		wallet.ID, wallet.OnboardingID, wallet.UserID, wallet.AccountID, wallet.Currency, string(wallet.Status),
		wallet.BlockReason, wallet.Version, wallet.CreatedAt, wallet.UpdatedAt)
	if err != nil {
		return fmt.Errorf("failed to store wallet %s: %w", wallet.ID, err)
	}

	return nil
}

// UpdateStatus writes the status of a wallet, if its version is still the one that was read.
func (r *WalletRepository) UpdateStatus(ctx context.Context, tx pgx.Tx, wallet *entity.Wallet) error {
	result, err := tx.Exec(ctx, `
		UPDATE wallets SET status = $3, block_reason = $4, version = $2 + 1, updated_at = $5
		WHERE id = $1 AND version = $2`,
		wallet.ID, wallet.Version, string(wallet.Status), wallet.BlockReason, wallet.UpdatedAt)
	if err != nil {
		return fmt.Errorf("failed to update wallet %s: %w", wallet.ID, err)
	}

	if result.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrStale, wallet.ID)
	}

	wallet.Version++

	return nil
}
