package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setLastChange moves the last change of a transfer, as if it had stopped moving then.
func setLastChange(t *testing.T, pool *pgxpool.Pool, id string, at time.Time, status entity.TransferStatus) {
	t.Helper()

	_, err := pool.Exec(context.Background(), "UPDATE transfers SET updated_at = $2, status = $3 WHERE id = $1", id, at, string(status))
	require.NoError(t, err)
}

// A transfer that is not final and has not moved for longer than the SLA is stuck.
func TestReviewRepository_FlagsStuckTransfersOnce(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	reviews := postgres.NewReviewRepository(pool)
	ctx := context.Background()

	sla := 2 * time.Minute
	old, recent := now.Add(-time.Hour), now.Add(-time.Minute)

	transfers := []struct {
		name      string
		status    entity.TransferStatus
		lastMoved time.Time
		wantStuck bool
	}{
		{name: "requested long ago", status: entity.TransferRequested, lastMoved: old, wantStuck: true},
		{name: "debited long ago", status: entity.TransferDebited, lastMoved: old, wantStuck: true},
		{name: "compensating long ago", status: entity.TransferCompensating, lastMoved: old, wantStuck: true},
		{name: "debited a minute ago", status: entity.TransferDebited, lastMoved: recent, wantStuck: false},
		{name: "completed long ago", status: entity.TransferCompleted, lastMoved: old, wantStuck: false},
		{name: "rejected long ago", status: entity.TransferRejected, lastMoved: old, wantStuck: false},
		{name: "reversed long ago", status: entity.TransferReversed, lastMoved: old, wantStuck: false},
	}

	want := map[string]entity.TransferStatus{}
	wantCounts := map[entity.TransferStatus]int64{}

	for _, tt := range transfers {
		transfer := newTransfer(t)
		create(t, repo, pool, transfer)
		setLastChange(t, pool, transfer.ID, tt.lastMoved, tt.status)

		if tt.wantStuck {
			want[transfer.ID] = tt.status
			wantCounts[tt.status]++
		}
	}

	flagged, err := reviews.FlagStuck(ctx, now.Add(-sla), now)
	require.NoError(t, err)

	got := map[string]entity.TransferStatus{}
	for _, stuck := range flagged {
		got[stuck.ID] = stuck.Status
	}

	assert.Equal(t, want, got, "Exactly the transfers that are not final and older than the SLA")

	again, err := reviews.FlagStuck(ctx, now.Add(-sla), now.Add(time.Minute))
	require.NoError(t, err)
	assert.Empty(t, again, "A transfer is sent to review once")

	counts, err := reviews.CountStuck(ctx, now.Add(-sla))
	require.NoError(t, err)
	assert.Equal(t, wantCounts, counts, "Stuck transfers are counted whether they were sent before or not")

	// The transfer shows when it was sent, with the time of the first request
	for id := range want {
		transfer, err := repo.FindByID(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, transfer.ReviewRequestedAt)
		assert.Equal(t, now, *transfer.ReviewRequestedAt)
	}
}

func TestReviewRepository_NothingStuck(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	reviews := postgres.NewReviewRepository(pool)

	transfer := newTransfer(t)
	create(t, repo, pool, transfer)

	flagged, err := reviews.FlagStuck(context.Background(), now.Add(-time.Hour), now)
	require.NoError(t, err)
	assert.Empty(t, flagged)

	counts, err := reviews.CountStuck(context.Background(), now.Add(-time.Hour))
	require.NoError(t, err)
	assert.Empty(t, counts)

	found, err := repo.FindByID(context.Background(), transfer.ID)
	require.NoError(t, err)
	assert.Nil(t, found.ReviewRequestedAt, "A transfer that is not stuck was never sent to review")
}
