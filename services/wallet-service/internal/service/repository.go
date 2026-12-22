package service

import (
	"context"

	"github.com/guttosm/x-wallet/services/wallet-service/internal/entity"
	"github.com/jackc/pgx/v5"
)

// WalletRepository stores the wallets. It reads and writes in the transaction it is given.
type WalletRepository interface {
	// FindByOnboarding reads the wallet an onboarding opened, or returns nil if it opened none.
	FindByOnboarding(ctx context.Context, tx pgx.Tx, onboardingID string) (*entity.Wallet, error)
	// FindForUpdate reads a wallet and locks it, or returns nil if there is none.
	FindForUpdate(ctx context.Context, tx pgx.Tx, id string) (*entity.Wallet, error)
	// FindByID reads a wallet, or returns nil if there is none.
	FindByID(ctx context.Context, tx pgx.Tx, id string) (*entity.Wallet, error)
	// Create stores a new wallet.
	Create(ctx context.Context, tx pgx.Tx, wallet *entity.Wallet) error
	// UpdateStatus writes the status of a wallet, if its version is still the one that was read.
	UpdateStatus(ctx context.Context, tx pgx.Tx, wallet *entity.Wallet) error
}
