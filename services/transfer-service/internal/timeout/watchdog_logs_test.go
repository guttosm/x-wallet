package timeout_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/timeout"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

//nolint:paralleltest // captures the default logger of the process
func TestWatchdog_Logs(t *testing.T) {
	tests := []struct {
		name string
		repo *fakeRepository
		want map[string]any
	}{
		{
			name: "a stuck transfer, findable by its saga",
			repo: &fakeRepository{flagged: []entity.StuckTransfer{{ID: "t-1", Status: entity.TransferDebited}}},
			want: map[string]any{
				"level": "WARN", "msg": "Transfer stuck past its SLA, sent to review",
				"transfer_id": "t-1", "saga_id": "t-1", "status": "DEBITED",
			},
		},
		{
			name: "a pass that failed",
			repo: &fakeRepository{flagErr: errDatabaseDown},
			want: map[string]any{
				"level": "ERROR", "msg": "database find_stuck_transfers internal",
				"dependency.name": "database", "dependency.operation": "find_stuck_transfers",
				"error.kind": "internal", "error.cause": "database down",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previous := slog.Default()
			t.Cleanup(func() { slog.SetDefault(previous) })

			var logs bytes.Buffer
			slog.SetDefault(logger.New(&logs, "test-service", logger.WithLevel(slog.LevelWarn)))

			// The second pass starts once the first one was logged, and stop waits for the last one
			stop := timeout.NewWatchdog(tt.repo, time.Millisecond, time.Minute).Start(context.Background())
			require.Eventually(t, func() bool { return tt.repo.calls() >= 2 }, 5*time.Second, time.Millisecond)
			stop()

			first, _, _ := strings.Cut(logs.String(), "\n")

			var line map[string]any
			require.NoError(t, json.Unmarshal([]byte(first), &line))

			for field, value := range tt.want {
				assert.Equal(t, value, line[field], field)
			}
		})
	}
}
