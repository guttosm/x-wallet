// Package postgres stores the KYC checks in PostgreSQL.
package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/guttosm/x-wallet/services/kyc-service/internal/entity"
	"github.com/jackc/pgx/v5"
)

// CheckRepository stores the checks.
type CheckRepository struct{}

// NewCheckRepository creates a new instance of CheckRepository.
//
// It returns the repository. It writes in the transaction it is given.
func NewCheckRepository() *CheckRepository {
	return &CheckRepository{}
}

// Find reads the check of an onboarding, locking it, or returns nil if it was never checked.
func (r *CheckRepository) Find(ctx context.Context, tx pgx.Tx, onboardingID string) (*entity.Check, error) {
	var check entity.Check

	err := tx.QueryRow(ctx, `
		SELECT onboarding_id::TEXT, cpf_hash, verified, reason, checked_at
		FROM kyc_checks WHERE onboarding_id = $1 FOR UPDATE`, onboardingID).
		Scan(&check.OnboardingID, &check.CPFHash, &check.Decision.Verified, &check.Decision.Reason, &check.CheckedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read the KYC check of %s: %w", onboardingID, err)
	}

	return &check, nil
}

// Save stores a check.
func (r *CheckRepository) Save(ctx context.Context, tx pgx.Tx, check entity.Check) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO kyc_checks (onboarding_id, cpf_hash, verified, reason, checked_at)
		VALUES ($1, $2, $3, $4, $5)`,
		check.OnboardingID, check.CPFHash, check.Decision.Verified, check.Decision.Reason, check.CheckedAt)
	if err != nil {
		return fmt.Errorf("failed to store the KYC check of %s: %w", check.OnboardingID, err)
	}

	return nil
}
