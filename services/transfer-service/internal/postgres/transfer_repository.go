// Package postgres implements the transfer-service repositories on PostgreSQL.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const insertTransfer = `
INSERT INTO transfers (id, source_account_id, destination_account_id, amount, currency,
                       status, failure_reason, version, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`

const insertTransition = `
INSERT INTO transfer_transitions (transfer_id, from_status, to_status, reason, occurred_at)
VALUES ($1, $2, $3, $4, $5)`

// The version is the guard: the row is only changed if nobody changed it since it was read.
const updateTransfer = `
UPDATE transfers
SET status = $2, failure_reason = $3, version = $4, updated_at = $5
WHERE id = $1 AND version = $6`

// One statement, so the transfer and its timeline come from the same snapshot.
const selectTransfer = `
SELECT t.id, t.source_account_id, t.destination_account_id, t.amount, t.currency,
       t.status, t.failure_reason, t.version, t.created_at, t.updated_at,
       tr.from_status, tr.to_status, tr.reason, tr.occurred_at, rv.requested_at
FROM transfers AS t
LEFT JOIN transfer_transitions AS tr ON tr.transfer_id = t.id
LEFT JOIN transfer_reviews AS rv ON rv.transfer_id = t.id
WHERE t.id = $1
ORDER BY tr.id`

// Only the transfer is locked. The transitions only ever grow, and a transaction that holds the
// transfer is the only one that adds to them.
const lockTransfer = `SELECT id FROM transfers WHERE id = $1 FOR UPDATE`

// ErrConcurrentUpdate is returned when a transfer was changed by someone else since it was read.
var ErrConcurrentUpdate = errors.New("transfer was changed concurrently")

// TransferRepository stores transfers in PostgreSQL.
type TransferRepository struct {
	// The connection pool of the service database.
	pool *pgxpool.Pool
}

// NewTransferRepository creates a new instance of TransferRepository.
func NewTransferRepository(pool *pgxpool.Pool) *TransferRepository {
	return &TransferRepository{pool: pool}
}

// Create stores a new transfer and the transitions it already has.
//
// On error, the transaction is left for the caller to roll back.
func (r *TransferRepository) Create(ctx context.Context, tx pgx.Tx, transfer *entity.Transfer) error {
	_, err := tx.Exec(ctx, insertTransfer,
		transfer.ID, transfer.SourceAccountID, transfer.DestinationAccountID, transfer.Amount, transfer.Currency,
		string(transfer.Status), transfer.FailureReason, transfer.Version, transfer.CreatedAt, transfer.UpdatedAt)
	if err != nil {
		return fmt.Errorf("failed to insert transfer: %w", err)
	}

	return insertTransitions(ctx, tx, transfer.ID, transfer.Transitions)
}

// FindByID retrieves a transfer and its timeline.
//
// It returns the transfer, or nil if there is none with this id, or the id is not a UUID.
func (r *TransferRepository) FindByID(ctx context.Context, id string) (*entity.Transfer, error) {
	return find(ctx, r.pool, selectTransfer, id)
}

// FindByIDForUpdate retrieves a transfer and its timeline, and locks the transfer.
//
// Another transaction that asks for the same transfer waits until this one ends. That is what makes
// two events for the same transfer, handled by two replicas, apply in turn.
//
// The lock and the read are two statements on purpose. A single SELECT ... FOR UPDATE that waited
// returns the new version of the row it locked, but the timeline it joins is the one from before the
// wait, without the step the other transaction saved. The second statement sees both as they are now.
//
// It returns the transfer, or nil if there is none with this id, or the id is not a UUID.
func (r *TransferRepository) FindByIDForUpdate(ctx context.Context, tx pgx.Tx, id string) (*entity.Transfer, error) {
	if uuid.Validate(id) != nil {
		return nil, nil
	}

	if _, err := tx.Exec(ctx, lockTransfer, id); err != nil {
		return nil, fmt.Errorf("failed to lock transfer: %w", err)
	}

	return find(ctx, tx, selectTransfer, id)
}

// Update stores the new state of a transfer, and the transitions it went through since it was read.
//
// The error is ErrConcurrentUpdate if the stored version is not readVersion.
func (r *TransferRepository) Update(ctx context.Context, tx pgx.Tx, transfer *entity.Transfer, readVersion int) error {
	// A transfer has one transition for each version, so the ones to save are those past the version it was read at
	if readVersion < 1 || readVersion > len(transfer.Transitions) {
		return fmt.Errorf("version %d does not fit a transfer with %d transitions", readVersion, len(transfer.Transitions))
	}

	// Fewer transitions than versions means that a step is missing, and the new ones would be too
	if transfer.Version != len(transfer.Transitions) {
		return fmt.Errorf("transfer at version %d has %d transitions", transfer.Version, len(transfer.Transitions))
	}

	result, err := tx.Exec(ctx, updateTransfer,
		transfer.ID, string(transfer.Status), transfer.FailureReason, transfer.Version, transfer.UpdatedAt, readVersion)
	if err != nil {
		return fmt.Errorf("failed to update transfer: %w", err)
	}

	if result.RowsAffected() == 0 {
		return ErrConcurrentUpdate
	}

	return insertTransitions(ctx, tx, transfer.ID, transfer.Transitions[readVersion:])
}

// insertTransitions adds transitions to the timeline of a transfer.
func insertTransitions(ctx context.Context, tx pgx.Tx, transferID string, transitions []entity.Transition) error {
	for _, transition := range transitions {
		// The creation has no previous state, which the table stores as null
		var from *string
		if transition.From != "" {
			from = new(string)
			*from = string(transition.From)
		}

		_, err := tx.Exec(ctx, insertTransition,
			transferID, from, string(transition.To), transition.Reason, transition.At)
		if err != nil {
			return fmt.Errorf("failed to insert transfer transition: %w", err)
		}
	}

	return nil
}

// querier is what both the pool and a transaction can do.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// find reads a transfer and its timeline with the statement given.
func find(ctx context.Context, db querier, statement, id string) (*entity.Transfer, error) {
	// A text that is not a UUID cannot be the id of any transfer, and would only make the database complain
	if uuid.Validate(id) != nil {
		return nil, nil
	}

	rows, err := db.Query(ctx, statement, id)
	if err != nil {
		return nil, fmt.Errorf("failed to query transfer: %w", err)
	}
	defer rows.Close()

	var transfer *entity.Transfer

	for rows.Next() {
		var (
			row        entity.Transfer
			status     string
			createdAt  time.Time
			updatedAt  time.Time
			from, to   *string
			reason     *string
			occurredAt *time.Time
			reviewAt   *time.Time
		)

		err := rows.Scan(&row.ID, &row.SourceAccountID, &row.DestinationAccountID, &row.Amount, &row.Currency,
			&status, &row.FailureReason, &row.Version, &createdAt, &updatedAt,
			&from, &to, &reason, &occurredAt, &reviewAt)
		if err != nil {
			return nil, fmt.Errorf("failed to read transfer: %w", err)
		}

		// Every row repeats the transfer, the first one builds it
		if transfer == nil {
			row.Status = entity.TransferStatus(status)
			row.CreatedAt = createdAt.UTC()
			row.UpdatedAt = updatedAt.UTC()

			if reviewAt != nil {
				at := reviewAt.UTC()
				row.ReviewRequestedAt = &at
			}

			transfer = &row
		}

		// A transfer with no timeline comes back as one row with null transition columns
		if to == nil {
			continue
		}

		transition := entity.Transition{To: entity.TransferStatus(*to), At: occurredAt.UTC()}
		if from != nil {
			transition.From = entity.TransferStatus(*from)
		}

		if reason != nil {
			transition.Reason = *reason
		}

		transfer.Transitions = append(transfer.Transitions, transition)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read transfer: %w", err)
	}

	return transfer, nil
}
