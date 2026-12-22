package live_test

import (
	"bytes"
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/live"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lockedBuffer is read by the test while the hub still writes to it.
type lockedBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buffer.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buffer.String()
}

//nolint:paralleltest // captures the default logger of the process
func TestHub_LogsTheConnectionItLost(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	logs := &lockedBuffer{}
	slog.SetDefault(logger.New(logs, "test-service"))

	// Nothing listens on this port
	pool, err := pgxpool.New(context.Background(), "postgres://user:hidden@127.0.0.1:1/none?sslmode=disable")
	require.NoError(t, err)
	defer pool.Close()

	stop := live.NewHub(pool).Start()
	defer stop()

	require.Eventually(t, func() bool { return logs.String() != "" }, 10*time.Second, 10*time.Millisecond)
	assert.Contains(t, logs.String(), `"msg":"database listen_transfers unavailable"`)
	assert.Contains(t, logs.String(), `"dependency.operation":"listen_transfers"`)
	assert.NotContains(t, logs.String(), "hidden")
}
