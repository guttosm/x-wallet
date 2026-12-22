// Package postgres implements the fraud-service repositories on PostgreSQL.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"github.com/jackc/pgx/v5"
)

// The lock belongs to the transaction and is released when it ends. Two accounts whose names hash
// to the same number share a lock, which only makes one of them wait for the other.
const lockAccount = `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`

// accountLockPrefix keeps the locks of accounts apart from any other advisory lock of the database.
const accountLockPrefix = "fraud-account:"

const selectDecision = `
SELECT transfer_id, account_id, amount, currency, status, rule, reason, requested_at, decided_at
FROM fraud_decisions
WHERE transfer_id = $1`

const selectDailyTotal = `
SELECT total_amount
FROM daily_totals
WHERE account_id = $1 AND day = $2 AND currency = $3`

const countApproved = `
SELECT count(*)
FROM fraud_decisions
WHERE account_id = $1 AND status = 'APPROVED' AND requested_at > $2 AND requested_at < $3`

const insertDecision = `
INSERT INTO fraud_decisions (transfer_id, account_id, amount, currency, status, rule, reason, requested_at, decided_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`

const addToDailyTotal = `
INSERT INTO daily_totals (account_id, day, currency, total_amount, transfer_count, updated_at)
VALUES ($1, $2, $3, $4, 1, $5)
ON CONFLICT (account_id, day, currency) DO UPDATE
SET total_amount   = daily_totals.total_amount + EXCLUDED.total_amount,
    transfer_count = daily_totals.transfer_count + 1,
    updated_at     = EXCLUDED.updated_at`

// DecisionRepository stores fraud decisions in PostgreSQL.
//
// Every method runs in the transaction it is given: a check reads the activity of an account and
// writes its decision as one unit, while it holds the account.
type DecisionRepository struct{}

// NewDecisionRepository creates a new instance of DecisionRepository.
func NewDecisionRepository() *DecisionRepository {
	return &DecisionRepository{}
}

// LockAccount holds an account until the transaction ends.
//
// Another transaction that asks for the same account waits until this one ends. Transfers are keyed
// by transfer and not by account, so two replicas can be checking two transfers of one account at
// the same time, and without the lock both would read the same activity.
func (r *DecisionRepository) LockAccount(ctx context.Context, tx pgx.Tx, accountID string) error {
	if _, err := tx.Exec(ctx, lockAccount, accountLockPrefix+accountID); err != nil {
		return fmt.Errorf("failed to lock account: %w", err)
	}

	return nil
}

// FindByTransferID retrieves the decision taken on a transfer.
//
// It returns the decision, or nil if there is none for this transfer, or the id is not a UUID.
func (r *DecisionRepository) FindByTransferID(ctx context.Context, tx pgx.Tx, transferID string) (*entity.Decision, error) {
	// A text that is not a UUID cannot be the id of any transfer, and would only make the database complain
	if uuid.Validate(transferID) != nil {
		return nil, nil
	}

	var (
		decision               entity.Decision
		status, rule           string
		requestedAt, decidedAt time.Time
	)

	err := tx.QueryRow(ctx, selectDecision, transferID).Scan(
		&decision.TransferID, &decision.AccountID, &decision.Amount, &decision.Currency,
		&status, &rule, &decision.Reason, &requestedAt, &decidedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to query fraud decision: %w", err)
	}

	decision.Status = entity.DecisionStatus(status)
	decision.Rule = entity.Rule(rule)
	decision.RequestedAt = requestedAt.UTC()
	decision.DecidedAt = decidedAt.UTC()

	return &decision, nil
}

// DailyTotal retrieves what an account was allowed to send on a day, in one currency.
//
// It returns the total in minor units, zero if nothing was approved on that day.
func (r *DecisionRepository) DailyTotal(ctx context.Context, tx pgx.Tx, accountID, currency string, day time.Time) (int64, error) {
	var total int64

	err := tx.QueryRow(ctx, selectDailyTotal, accountID, day, currency).Scan(&total)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}

	if err != nil {
		return 0, fmt.Errorf("failed to query daily total: %w", err)
	}

	return total, nil
}

// CountApproved counts the approved transfers of an account that were requested in a period.
func (r *DecisionRepository) CountApproved(ctx context.Context, tx pgx.Tx, accountID string, after, before time.Time) (int, error) {
	var n int

	if err := tx.QueryRow(ctx, countApproved, accountID, after, before).Scan(&n); err != nil {
		return 0, fmt.Errorf("failed to count approved transfers: %w", err)
	}

	return n, nil
}

// Save stores the decision taken on a transfer.
//
//   - An approved transfer is added to the total of its account, day and currency in the same
//     transaction, so the totals always agree with the decisions.
//   - A rejected transfer is recorded and counts for nothing: it moves no money.
//
// On error, the transaction is left for the caller to roll back.
func (r *DecisionRepository) Save(ctx context.Context, tx pgx.Tx, decision *entity.Decision) error {
	_, err := tx.Exec(ctx, insertDecision,
		decision.TransferID, decision.AccountID, decision.Amount, decision.Currency,
		string(decision.Status), string(decision.Rule), decision.Reason, decision.RequestedAt, decision.DecidedAt)
	if err != nil {
		return fmt.Errorf("failed to insert fraud decision: %w", err)
	}

	if !decision.Approved() {
		return nil
	}

	_, err = tx.Exec(ctx, addToDailyTotal,
		decision.AccountID, decision.Day(), decision.Currency, decision.Amount, decision.DecidedAt)
	if err != nil {
		return fmt.Errorf("failed to add to daily total: %w", err)
	}

	return nil
}
