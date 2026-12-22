package database_test

import (
	"context"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/guttosm/x-wallet/pkg/database"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testMigrations = fstest.MapFS{
	"00001_create_widgets.sql": {Data: []byte(`-- +goose Up
CREATE TABLE widgets (id BIGINT PRIMARY KEY, name TEXT NOT NULL);

-- +goose Down
DROP TABLE widgets;
`)},
	"00002_add_widget_color.sql": {Data: []byte(`-- +goose Up
ALTER TABLE widgets ADD COLUMN color TEXT;

-- +goose Down
ALTER TABLE widgets DROP COLUMN color;
`)},
}

func appliedVersions(t *testing.T, pool *pgxpool.Pool) []int64 {
	t.Helper()

	rows, err := pool.Query(context.Background(),
		"SELECT version_id FROM goose_db_version WHERE version_id > 0 ORDER BY version_id")
	require.NoError(t, err)
	defer rows.Close()

	var versions []int64
	for rows.Next() {
		var version int64
		require.NoError(t, rows.Scan(&version))
		versions = append(versions, version)
	}
	require.NoError(t, rows.Err())

	return versions
}

func TestMigrate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// replicas is how many callers migrate at the same time, and rounds how many times they do it
		replicas int
		rounds   int
	}{
		{name: "applies the pending migrations", replicas: 1, rounds: 1},
		{name: "does nothing when the schema is up to date", replicas: 1, rounds: 2},
		{name: "replicas starting together apply each migration once", replicas: 4, rounds: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pool := testutil.NewPostgresPool(t)

			for range tt.rounds {
				errs := make([]error, tt.replicas)

				var wg sync.WaitGroup
				for i := range tt.replicas {
					wg.Add(1)
					go func() {
						defer wg.Done()
						errs[i] = database.MigrateContext(context.Background(), pool, testMigrations)
					}()
				}
				wg.Wait()

				for _, err := range errs {
					require.NoError(t, err)
				}
			}

			assert.Equal(t, []int64{1, 2}, appliedVersions(t, pool))

			// The second migration added the column, and the pool is still usable after migrating
			_, err := pool.Exec(context.Background(), "INSERT INTO widgets (id, name, color) VALUES (1, 'gear', 'blue')")
			assert.NoError(t, err)
		})
	}
}

func TestMigrate_FailingMigration(t *testing.T) {
	t.Parallel()

	pool := testutil.NewPostgresPool(t)

	broken := fstest.MapFS{
		"00001_broken.sql": {Data: []byte("-- +goose Up\nCREATE TABLE widgets (id NOT_A_TYPE);\n")},
	}

	err := database.MigrateContext(context.Background(), pool, broken)

	assert.Error(t, err)
	assert.Empty(t, appliedVersions(t, pool))
}

// A service told to stop while it starts does not go on to change the schema.
func TestMigrateContext_StopsWhenTheContextIsCancelled(t *testing.T) {
	t.Parallel()

	pool := testutil.NewPostgresPool(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := database.MigrateContext(ctx, pool, testMigrations)

	require.ErrorIs(t, err, context.Canceled)

	// Nothing was applied, and migrating again works
	require.NoError(t, database.MigrateContext(context.Background(), pool, testMigrations))
	assert.Equal(t, []int64{1, 2}, appliedVersions(t, pool))
}
