package service

import (
	"context"

	"github.com/guttosm/x-wallet/services/kyc-service/internal/entity"
	"github.com/jackc/pgx/v5"
)

// CheckRepository stores the checks, in the transaction it is given.
type CheckRepository interface {
	// Find reads the check of an onboarding, locking it, or returns nil if it was never checked.
	Find(ctx context.Context, tx pgx.Tx, onboardingID string) (*entity.Check, error)

	// Save stores a check.
	Save(ctx context.Context, tx pgx.Tx, check entity.Check) error
}
