package timeout_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/timeout"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errDatabaseDown = errors.New("database down")

// fakeRepository records the moments it was asked about and answers what the test set.
type fakeRepository struct {
	mu       sync.Mutex
	flagged  []entity.StuckTransfer
	counts   map[entity.TransferStatus]int64
	flagErr  error
	countErr error
	befores  []time.Time
}

func (f *fakeRepository) FlagStuck(_ context.Context, before, _ time.Time) ([]entity.StuckTransfer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.befores = append(f.befores, before)

	return f.flagged, f.flagErr
}

func (f *fakeRepository) CountStuck(context.Context, time.Time) (map[entity.TransferStatus]int64, error) {
	return f.counts, f.countErr
}

func (f *fakeRepository) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return len(f.befores)
}

func TestWatchdog_Pass(t *testing.T) {
	t.Parallel()

	stuck := []entity.StuckTransfer{{ID: "t-1", Status: entity.TransferDebited}}

	tests := []struct {
		name        string
		repo        *fakeRepository
		wantFlagged []entity.StuckTransfer
		wantErr     error
	}{
		{
			name:        "returns what it sent to review",
			repo:        &fakeRepository{flagged: stuck, counts: map[entity.TransferStatus]int64{entity.TransferDebited: 1}},
			wantFlagged: stuck,
		},
		{name: "nothing stuck", repo: &fakeRepository{}},
		{name: "a failed flag is reported", repo: &fakeRepository{flagErr: errDatabaseDown}, wantErr: errDatabaseDown},
		{
			name:        "a failed count still returns what was flagged",
			repo:        &fakeRepository{flagged: stuck, countErr: errDatabaseDown},
			wantFlagged: stuck,
			wantErr:     errDatabaseDown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			watchdog := timeout.NewWatchdog(tt.repo, time.Minute, 2*time.Minute)

			flagged, err := watchdog.Pass(context.Background())

			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantFlagged, flagged)

			// The transfers older than the SLA are the stuck ones
			require.Len(t, tt.repo.befores, 1)
			assert.WithinDuration(t, time.Now().Add(-2*time.Minute), tt.repo.befores[0], 5*time.Second)
		})
	}
}

func TestWatchdog_Start(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		interval time.Duration
		sla      time.Duration
		wantRuns bool
	}{
		{name: "runs every interval", interval: 5 * time.Millisecond, sla: time.Minute, wantRuns: true},
		{name: "an interval of zero turns it off", interval: 0, sla: time.Minute},
		{name: "an SLA of zero turns it off", interval: 5 * time.Millisecond, sla: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			repo := &fakeRepository{}
			stop := timeout.NewWatchdog(repo, tt.interval, tt.sla).Start(context.Background())

			if tt.wantRuns {
				require.Eventually(t, func() bool { return repo.calls() >= 3 }, 5*time.Second, 5*time.Millisecond)
				stop()

				return
			}

			time.Sleep(30 * time.Millisecond)
			stop()
			assert.Zero(t, repo.calls())
		})
	}
}
