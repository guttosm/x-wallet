package database_test

import (
	"context"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/database"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConnectPostgres(t *testing.T) {
	t.Parallel()

	pool, err := database.ConnectPostgresContext(context.Background(), testutil.NewPostgresURL(t))
	require.NoError(t, err, "Failed to connect to PostgreSQL")
	t.Cleanup(pool.Close)

	var result int
	err = pool.QueryRow(context.Background(), "SELECT 1").Scan(&result)
	assert.NoError(t, err)
	assert.Equal(t, 1, result)
}

func TestPoolConfig_MaxConns(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		url  string
		want int32
	}{
		{"a service has 16 connections", "postgres://u:p@localhost:5432/db?sslmode=disable", 16},
		{"the URL can say otherwise", "postgres://u:p@localhost:5432/db?sslmode=disable&pool_max_conns=40", 40},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			config, err := database.PoolConfig(tt.url)

			require.NoError(t, err)
			assert.Equal(t, tt.want, config.MaxConns)
		})
	}
}

func TestConnectPostgres_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		url  string
	}{
		{name: "invalid URL", url: "not-a-valid-url"},
		// Port 1 is never a PostgreSQL server, so the ping must fail fast
		{name: "unreachable server", url: "postgres://test:test@127.0.0.1:1/test_db?sslmode=disable&connect_timeout=2"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pool, err := database.ConnectPostgresContext(context.Background(), tt.url)

			assert.Error(t, err)
			assert.Nil(t, pool)
		})
	}
}

// A service told to stop while it starts must not wait for a database that does not answer.
func TestConnectPostgresContext_StopsWhenTheContextIsCancelled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	started := time.Now()

	// 192.0.2.1 is reserved for documentation and never answers, so only the context ends the attempt
	pool, err := database.ConnectPostgresContext(ctx, "postgres://test:test@192.0.2.1:5432/test_db?sslmode=disable")

	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, pool)
	assert.Less(t, time.Since(started), 5*time.Second, "The attempt did not wait for its own timeout")
}
