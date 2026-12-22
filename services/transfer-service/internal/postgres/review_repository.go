package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// flagStuck sends to review the transfers that are not final and did not move since $1. The
// primary key of transfer_reviews makes it once per transfer, whichever replica gets there first.
const flagStuck = `
INSERT INTO transfer_reviews (transfer_id, status, requested_at)
SELECT id, status, $2
FROM transfers
WHERE status NOT IN ('COMPLETED', 'REJECTED', 'REVERSED')
  AND updated_at < $1
ORDER BY updated_at
ON CONFLICT (transfer_id) DO NOTHING
RETURNING transfer_id::TEXT, status`

// countStuck counts the transfers that are not final and did not move since $1, by state.
const countStuck = `
SELECT status, count(*)
FROM transfers
WHERE status NOT IN ('COMPLETED', 'REJECTED', 'REVERSED')
  AND updated_at < $1
GROUP BY status`

// ReviewRepository finds the transfers that take longer than the SLA of the saga.
type ReviewRepository struct {
	pool *pgxpool.Pool
}

// NewReviewRepository creates a new instance of ReviewRepository.
func NewReviewRepository(pool *pgxpool.Pool) *ReviewRepository {
	return &ReviewRepository{pool: pool}
}

// FlagStuck sends to review the transfers that are not final and have not moved since a moment.
//
// It returns the transfers sent to review by this call. One already sent is not sent again.
func (r *ReviewRepository) FlagStuck(ctx context.Context, before, now time.Time) ([]entity.StuckTransfer, error) {
	rows, err := r.pool.Query(ctx, flagStuck, before, now)
	if err != nil {
		return nil, fmt.Errorf("failed to flag stuck transfers: %w", err)
	}

	flagged, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (entity.StuckTransfer, error) {
		var (
			stuck  entity.StuckTransfer
			status string
		)

		err := row.Scan(&stuck.ID, &status)
		stuck.Status = entity.TransferStatus(status)

		return stuck, err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read flagged transfers: %w", err)
	}

	return flagged, nil
}

// CountStuck counts the transfers that are not final and have not moved since a moment, by state,
// whether they were sent to review already or not.
//
// It returns how many are stuck in each state. States with none are absent.
func (r *ReviewRepository) CountStuck(ctx context.Context, before time.Time) (map[entity.TransferStatus]int64, error) {
	rows, err := r.pool.Query(ctx, countStuck, before)
	if err != nil {
		return nil, fmt.Errorf("failed to count stuck transfers: %w", err)
	}

	counts := map[entity.TransferStatus]int64{}

	var (
		status string
		count  int64
	)

	_, err = pgx.ForEachRow(rows, []any{&status, &count}, func() error {
		counts[entity.TransferStatus(status)] = count
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read stuck transfers: %w", err)
	}

	return counts, nil
}
