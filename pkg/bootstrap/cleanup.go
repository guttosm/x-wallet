package bootstrap

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// The pace of the cleanup of a service.
const (
	cleanupInterval = time.Hour
	cleanupTimeout  = 10 * time.Minute
)

// Cleaner deletes rows of one table that are past their retention, and says how many. It is
// idempotency.DeleteExpired, inbox.DeleteProcessed or outbox.DeletePublished.
type Cleaner func(ctx context.Context, pool *pgxpool.Pool) (int64, error)

// StartCleanup deletes what a service no longer needs, once when it starts and then every hour.
//
//   - A cleaner that fails does not stop the others, and the next run tries it again.
//   - Every replica runs it. They skip the rows another one is deleting.
//
// The returned function stops the cleanup and waits for the run in progress to end.
func StartCleanup(pool *pgxpool.Pool, cleaners ...Cleaner) (stop func()) {
	return Every("cleanup", cleanupInterval, cleanupTimeout, func(ctx context.Context) error {
		return clean(ctx, pool, cleaners)
	})
}

// clean runs every cleaner once.
func clean(ctx context.Context, pool *pgxpool.Pool, cleaners []Cleaner) error {
	var (
		total int64
		errs  []error
	)

	for _, cleaner := range cleaners {
		deleted, err := cleaner(ctx, pool)
		total += deleted

		if err != nil {
			errs = append(errs, err)
		}
	}

	if total > 0 {
		slog.InfoContext(ctx, "Old rows deleted", "rows", total)
	}

	return errors.Join(errs...)
}
