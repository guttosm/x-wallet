package service

import (
	"context"
	"time"

	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"github.com/jackc/pgx/v5"
)

// DecisionRepository defines the interface for interacting with the persistent storage of fraud decisions.
type DecisionRepository interface {
	// LockAccount holds an account until the transaction ends.
	LockAccount(ctx context.Context, tx pgx.Tx, accountID string) error

	// FindByTransferID retrieves the decision taken on a transfer.
	//
	// It returns the decision, or nil if the transfer was not checked yet.
	FindByTransferID(ctx context.Context, tx pgx.Tx, transferID string) (*entity.Decision, error)

	// DailyTotal retrieves what an account was allowed to send on a day, in one currency.
	//
	//   - currency: the ISO 4217 code. Amounts in different currencies are never added up.
	//
	// It returns the total in minor units, zero if nothing was approved on that day.
	DailyTotal(ctx context.Context, tx pgx.Tx, accountID, currency string, day time.Time) (int64, error)

	// CountApproved counts the approved transfers of an account that were requested in a period.
	CountApproved(ctx context.Context, tx pgx.Tx, accountID string, after, before time.Time) (int, error)

	// Save stores the decision taken on a transfer.
	//
	//   - tx: the transaction to write in. Nothing is visible until the caller commits it.
	//
	// It fails for a transfer that already has a decision.
	Save(ctx context.Context, tx pgx.Tx, decision *entity.Decision) error
}
