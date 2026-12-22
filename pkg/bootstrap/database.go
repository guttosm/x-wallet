package bootstrap

import (
	"context"
	"io/fs"

	"github.com/guttosm/x-wallet/pkg/database"
	"github.com/jackc/pgx/v5/pgxpool"
)

// OpenDatabase connects to the database of a service and brings its schema up to date.
//
//   - ctx: cancelled when the process must stop: the connection and the migrations give up with it.
//
// It returns the connection pool, with every migration applied. The caller closes it. On error, the
// pool is already closed then.
func OpenDatabase(ctx context.Context, databaseURL string, migrations fs.FS) (*pgxpool.Pool, error) {
	pool, err := database.ConnectPostgresContext(ctx, databaseURL)
	if err != nil {
		return nil, err
	}

	if err := database.MigrateContext(ctx, pool, migrations); err != nil {
		pool.Close()
		return nil, err
	}

	return pool, nil
}
