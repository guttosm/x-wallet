package bootstrap_test

import (
	"context"
	"testing"
	"testing/fstest"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var widgetMigrations = fstest.MapFS{
	"00001_create_widgets.sql": {Data: []byte(`-- +goose Up
CREATE TABLE widgets (id BIGINT PRIMARY KEY, name TEXT NOT NULL);

-- +goose Down
DROP TABLE widgets;
`)},
}

func TestOpenDatabase(t *testing.T) {
	t.Parallel()

	pool, err := bootstrap.OpenDatabase(context.Background(), testutil.NewPostgresURL(t), widgetMigrations)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	// The schema is there, and the pool is ready to use
	_, err = pool.Exec(context.Background(), "INSERT INTO widgets (id, name) VALUES (1, 'gear')")
	assert.NoError(t, err)
}

func TestOpenDatabase_Failures(t *testing.T) {
	t.Parallel()

	broken := fstest.MapFS{
		"00001_broken.sql": {Data: []byte("-- +goose Up\nCREATE TABLE widgets (id NOT_A_TYPE);\n")},
	}

	tests := []struct {
		name string
		// databaseURL returns the URL to connect to
		databaseURL func(t *testing.T) string
		migrations  fstest.MapFS
	}{
		{
			name:        "the URL is not valid",
			databaseURL: func(*testing.T) string { return "not-a-valid-url" },
			migrations:  widgetMigrations,
		},
		{
			name:        "a migration fails",
			databaseURL: testutil.NewPostgresURL,
			migrations:  broken,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pool, err := bootstrap.OpenDatabase(context.Background(), tt.databaseURL(t), tt.migrations)

			assert.Error(t, err)
			assert.Nil(t, pool, "No pool is left open for the caller to close")
		})
	}
}

func TestOpenDatabase_StopsWhenTheContextIsCancelled(t *testing.T) {
	t.Parallel()

	databaseURL := testutil.NewPostgresURL(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	pool, err := bootstrap.OpenDatabase(ctx, databaseURL, widgetMigrations)

	assert.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, pool)
}
