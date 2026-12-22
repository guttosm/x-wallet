package testutil

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"

	"github.com/guttosm/x-wallet/pkg/database"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// ApplyMigrations applies migration files from disk to the database, in the order given.
//
//   - Tests use the migrations the services run, not a copy, so they cannot drift from the real
//     schema.
//   - paths: the migration files. Their names must sort in the order they apply.
func ApplyMigrations(t *testing.T, pool *pgxpool.Pool, paths ...string) {
	t.Helper()

	migrations := fstest.MapFS{}

	for _, path := range paths {
		data, err := os.ReadFile(path)
		require.NoError(t, err, "Failed to read migration")

		migrations[filepath.Base(path)] = &fstest.MapFile{Data: data}
	}

	require.NoError(t, database.MigrateContext(context.Background(), pool, migrations), "Failed to apply migrations")
}

// NewMigratedPostgresPool creates a database with the migrations of a service applied.
//
// The database belongs to the test alone, as with NewPostgresPool, so tests can run in parallel.
func NewMigratedPostgresPool(t *testing.T, migrations fs.FS) *pgxpool.Pool {
	t.Helper()

	pool := NewPostgresPool(t)

	require.NoError(t, database.MigrateContext(context.Background(), pool, migrations), "Failed to apply migrations")

	return pool
}
