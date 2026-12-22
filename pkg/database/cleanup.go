package database

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// deleteBatch is how many rows one statement deletes, so no transaction holds many locks or runs
// for long.
const deleteBatch = 5000

// DeleteInBatches runs a DELETE until nothing is left for it, each batch in a transaction of its own.
//
//   - statement: a DELETE that takes the moment as $1 and the most rows to delete as $2.
//   - before: the moment. Rows older than it are deleted.
//
// It returns how many rows were deleted, the ones before a failure included.
func DeleteInBatches(ctx context.Context, pool *pgxpool.Pool, statement string, before time.Time) (int64, error) {
	var deleted int64

	for {
		result, err := pool.Exec(ctx, statement, before, deleteBatch)
		if err != nil {
			return deleted, fmt.Errorf("failed to delete old rows: %w", err)
		}

		deleted += result.RowsAffected()

		if result.RowsAffected() < deleteBatch {
			return deleted, nil
		}
	}
}
