package live_test

import (
	"context"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/live"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const wait = 3 * time.Second

// notify announces a change in a transaction, committed or rolled back.
func notify(t *testing.T, pool *pgxpool.Pool, transferID string, commit bool) {
	t.Helper()

	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)

	require.NoError(t, live.Notify(ctx, tx, transferID))

	if commit {
		require.NoError(t, tx.Commit(ctx))
	} else {
		require.NoError(t, tx.Rollback(ctx))
	}
}

func woken(changes <-chan struct{}, within time.Duration) bool {
	select {
	case <-changes:
		return true
	case <-time.After(within):
		return false
	}
}

// subscribed waits until the hub listens: a notification sent before LISTEN is not delivered.
func subscribed(t *testing.T, pool *pgxpool.Pool, hub *live.Hub) {
	t.Helper()

	probe, unsubscribe := hub.Subscribe("probe")
	defer unsubscribe()

	require.Eventually(t, func() bool {
		notify(t, pool, "probe", true)
		return woken(probe, 100*time.Millisecond)
	}, wait, 50*time.Millisecond, "The hub must listen")
}

func TestHub(t *testing.T) {
	t.Parallel()

	t.Run("a committed change wakes the streams of that transfer only", func(t *testing.T) {
		t.Parallel()

		pool := testutil.NewPostgresPool(t)
		hub := live.NewHub(pool)
		stop := hub.Start()
		t.Cleanup(stop)
		subscribed(t, pool, hub)

		first, unsubscribeFirst := hub.Subscribe("t-1")
		defer unsubscribeFirst()

		second, unsubscribeSecond := hub.Subscribe("t-1")
		defer unsubscribeSecond()

		other, unsubscribeOther := hub.Subscribe("t-2")
		defer unsubscribeOther()

		notify(t, pool, "t-1", true)

		assert.True(t, woken(first, wait))
		assert.True(t, woken(second, wait), "Every stream of the transfer is woken")
		assert.False(t, woken(other, 200*time.Millisecond), "Another transfer is not")
	})

	t.Run("a change rolled back wakes nothing", func(t *testing.T) {
		t.Parallel()

		pool := testutil.NewPostgresPool(t)
		hub := live.NewHub(pool)
		stop := hub.Start()
		t.Cleanup(stop)
		subscribed(t, pool, hub)

		changes, unsubscribe := hub.Subscribe("t-1")
		defer unsubscribe()

		notify(t, pool, "t-1", false)

		assert.False(t, woken(changes, 500*time.Millisecond))
	})

	t.Run("stopping closes every subscription", func(t *testing.T) {
		t.Parallel()

		pool := testutil.NewPostgresPool(t)
		hub := live.NewHub(pool)
		stop := hub.Start()

		changes, unsubscribe := hub.Subscribe("t-1")
		stop()
		unsubscribe()

		_, open := <-changes
		assert.False(t, open)

		late, _ := hub.Subscribe("t-2")
		_, open = <-late
		assert.False(t, open, "A subscription after the stop is closed at once")
	})
}
