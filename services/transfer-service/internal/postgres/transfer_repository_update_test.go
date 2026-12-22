package postgres_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/postgres"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUpdate_StoresTheNewStateAndOnlyTheNewTransitions(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	ctx := context.Background()
	transfer := newTransfer(t)

	create(t, repo, pool, transfer)

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)

	read, err := repo.FindByIDForUpdate(ctx, tx, transfer.ID)
	require.NoError(t, err)
	require.NotNil(t, read)

	// Two steps at once, as when an event arrives ahead of the one before it
	changed, err := read.Reach(entity.TransferRejected, "insufficient funds", now.Add(time.Second))
	require.NoError(t, err)
	require.True(t, changed)

	require.NoError(t, repo.Update(ctx, tx, read, 1))
	require.NoError(t, tx.Commit(ctx))

	found, err := repo.FindByID(ctx, transfer.ID)
	require.NoError(t, err)
	require.NotNil(t, found)

	assert.Equal(t, entity.TransferRejected, found.Status)
	assert.Equal(t, "insufficient funds", found.FailureReason)
	assert.Equal(t, 2, found.Version)
	assert.Equal(t, now.Add(time.Second), found.UpdatedAt)
	assert.Equal(t, now, found.CreatedAt)
	assert.Equal(t, read.Transitions, found.Transitions, "The creation was kept and the new step added once")

	var rows int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM transfer_transitions").Scan(&rows))
	assert.Equal(t, 2, rows)
}

func TestUpdate_SavesEveryStepOfAJump(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	ctx := context.Background()
	transfer := newTransfer(t)

	create(t, repo, pool, transfer)

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)

	read, err := repo.FindByIDForUpdate(ctx, tx, transfer.ID)
	require.NoError(t, err)

	_, err = read.Reach(entity.TransferDebited, "", now.Add(time.Second))
	require.NoError(t, err)
	require.NoError(t, repo.Update(ctx, tx, read, 1))
	require.NoError(t, tx.Commit(ctx))

	found, err := repo.FindByID(ctx, transfer.ID)
	require.NoError(t, err)

	assert.Equal(t, entity.TransferDebited, found.Status)
	assert.Equal(t, 3, found.Version)
	require.Len(t, found.Transitions, 3)
	assert.Equal(t, entity.TransferFraudApproved, found.Transitions[1].To, "The step in between is in the timeline")
	assert.Equal(t, entity.TransferDebited, found.Transitions[2].To)
}

func TestUpdate_RefusesAChangeMadeOnAStaleRead(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	ctx := context.Background()
	transfer := newTransfer(t)

	create(t, repo, pool, transfer)

	// Someone else moves the transfer first
	other := *transfer
	other.Transitions = append([]entity.Transition(nil), transfer.Transitions...)
	require.NoError(t, other.TransitionTo(entity.TransferFraudApproved, "", now.Add(time.Second)))

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, repo.Update(ctx, tx, &other, 1))
	require.NoError(t, tx.Commit(ctx))

	// This writer still believes the transfer is at version 1
	stale := newTransfer(t)
	stale.ID = transfer.ID
	require.NoError(t, stale.TransitionTo(entity.TransferRejected, "fraud", now.Add(2*time.Second)))

	tx, err = pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	err = repo.Update(ctx, tx, stale, 1)

	assert.ErrorIs(t, err, postgres.ErrConcurrentUpdate)
}

func TestUpdate_RollsBackWithTheTransaction(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	ctx := context.Background()
	transfer := newTransfer(t)

	create(t, repo, pool, transfer)

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)

	read, err := repo.FindByIDForUpdate(ctx, tx, transfer.ID)
	require.NoError(t, err)
	require.NoError(t, read.TransitionTo(entity.TransferFraudApproved, "", now.Add(time.Second)))
	require.NoError(t, repo.Update(ctx, tx, read, 1))
	require.NoError(t, tx.Rollback(ctx))

	found, err := repo.FindByID(ctx, transfer.ID)
	require.NoError(t, err)

	assert.Equal(t, entity.TransferRequested, found.Status)
	assert.Equal(t, 1, found.Version)
	assert.Len(t, found.Transitions, 1)
}

func TestUpdate_InvalidReadVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		readVersion int
	}{
		{name: "version before the first", readVersion: 0},
		// The transfer has one transition, so it cannot have been read at version 2
		{name: "version ahead of the timeline", readVersion: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			repo, pool := newRepository(t)
			ctx := context.Background()
			transfer := newTransfer(t)

			create(t, repo, pool, transfer)

			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()

			assert.Error(t, repo.Update(ctx, tx, transfer, tt.readVersion))
		})
	}
}

func TestFindByIDForUpdate_MakesTheNextWriterWait(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	ctx := context.Background()
	transfer := newTransfer(t)

	create(t, repo, pool, transfer)

	first, err := pool.Begin(ctx)
	require.NoError(t, err)

	_, err = repo.FindByIDForUpdate(ctx, first, transfer.ID)
	require.NoError(t, err)

	// A second replica gets an event for the same transfer
	var (
		wg      sync.WaitGroup
		gotLock = make(chan struct{})
	)

	wg.Add(1)
	go func() {
		defer wg.Done()

		second, err := pool.Begin(ctx)
		if !assert.NoError(t, err) {
			return
		}
		defer func() { _ = second.Rollback(ctx) }()

		_, err = repo.FindByIDForUpdate(ctx, second, transfer.ID)
		assert.NoError(t, err)

		close(gotLock)
	}()

	select {
	case <-gotLock:
		t.Fatal("The second transaction read the transfer while the first one held it")
	case <-time.After(500 * time.Millisecond):
	}

	require.NoError(t, first.Commit(ctx))

	// The wait is long on purpose: the machine may be busy with the tests that run in parallel
	select {
	case <-gotLock:
	case <-time.After(30 * time.Second):
		t.Fatal("The second transaction did not get the transfer after the first one ended")
	}

	wg.Wait()
}

// Two events of one transfer arrive together: the one that waits must see the step the other saved,
// or its own step is missing from the timeline.
func TestFindByIDForUpdate_ReadsTheStepSavedWhileItWaited(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	ctx := context.Background()
	transfer := newTransfer(t)

	create(t, repo, pool, transfer)

	first, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = first.Rollback(ctx) }()

	approved, err := repo.FindByIDForUpdate(ctx, first, transfer.ID)
	require.NoError(t, err)
	require.NoError(t, approved.TransitionTo(entity.TransferFraudApproved, "", now.Add(time.Second)))
	require.NoError(t, repo.Update(ctx, first, approved, 1))

	second, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = second.Rollback(ctx) }()

	type result struct {
		transfer *entity.Transfer
		err      error
	}

	read := make(chan result, 1)
	go func() {
		found, err := repo.FindByIDForUpdate(ctx, second, transfer.ID)
		read <- result{transfer: found, err: err}
	}()

	require.Eventually(t, func() bool {
		var waiting bool
		err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting)

		return err == nil && waiting
	}, 30*time.Second, 20*time.Millisecond, "The second transaction must wait for the first one")

	require.NoError(t, first.Commit(ctx))

	got := <-read
	require.NoError(t, got.err)
	assert.Equal(t, 2, got.transfer.Version)
	require.Len(t, got.transfer.Transitions, 2, "The timeline must have the step the first transaction saved")

	require.NoError(t, got.transfer.TransitionTo(entity.TransferRejected, "insufficient funds", now.Add(2*time.Second)))
	require.NoError(t, repo.Update(ctx, second, got.transfer, 2))
	require.NoError(t, second.Commit(ctx))

	found, err := repo.FindByID(ctx, transfer.ID)
	require.NoError(t, err)
	require.Len(t, found.Transitions, 3)
	assert.Equal(t, entity.TransferRejected, found.Transitions[2].To)
}

func TestUpdate_RefusesATimelineWithAStepMissing(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	ctx := context.Background()
	transfer := newTransfer(t)

	create(t, repo, pool, transfer)
	require.NoError(t, transfer.TransitionTo(entity.TransferFraudApproved, "", now.Add(time.Second)))

	transfer.Transitions = transfer.Transitions[1:]

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	assert.Error(t, repo.Update(ctx, tx, transfer, 1))
}

func TestFindByIDForUpdate_UnknownTransfer(t *testing.T) {
	t.Parallel()

	// Nothing is written, so the cases read the same empty database
	repo, pool := newRepository(t)

	tests := []struct {
		name string
		id   string
	}{
		{name: "transfer that does not exist", id: uuid.NewString()},
		{name: "id that is not a UUID", id: "not-a-uuid"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()

			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()

			found, err := repo.FindByIDForUpdate(ctx, tx, tt.id)

			require.NoError(t, err)
			assert.Nil(t, found)
		})
	}
}
