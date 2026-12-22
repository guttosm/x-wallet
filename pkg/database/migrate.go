package database

import (
	"context"
	"io/fs"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

// migrateTimeout is how long applying the pending migrations may take.
const migrateTimeout = time.Minute

// MigrateContext applies every pending migration found in fsys.
//
//   - Takes a PostgreSQL advisory lock, so replicas starting together apply each migration only
//     once.
//   - Applies the pending migrations in version order and records them in the goose_db_version
//     table.
//   - Does nothing when the database is already up to date.
//   - Gives up after one minute, or as soon as ctx is cancelled. A migration that was interrupted
//     is rolled back.
//
// It fails if the lock cannot be taken, a migration fails or ctx is cancelled.
func MigrateContext(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) error {
	ctx, cancel := context.WithTimeout(ctx, migrateTimeout)
	defer cancel()

	// goose needs database/sql. Closing this handle does not close the pool.
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }()

	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return err
	}

	provider, err := goose.NewProvider(goose.DialectPostgres, db, fsys, goose.WithSessionLocker(locker))
	if err != nil {
		return err
	}

	results, err := provider.Up(ctx)
	for _, result := range results {
		if result.Error == nil {
			slog.InfoContext(ctx, "Migration applied", "migration_version", result.Source.Version, "file", result.Source.Path)
		}
	}
	if err != nil {
		return err
	}

	version, err := provider.GetDBVersion(ctx)
	if err != nil {
		return err
	}

	slog.InfoContext(ctx, "Database schema up to date", "migration_version", version)

	return nil
}
