package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/transfer-service/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var now = time.Date(2026, 12, 3, 14, 7, 31, 123456000, time.UTC)

// newRepository has a database of its own, so the tests can run in parallel.
func newRepository(t *testing.T) (*postgres.TransferRepository, *pgxpool.Pool) {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)

	return postgres.NewTransferRepository(pool), pool
}

func newTransfer(t *testing.T) *entity.Transfer {
	t.Helper()

	transfer, err := entity.NewTransfer("acc-source", "acc-destination", 1500, "BRL", now)
	require.NoError(t, err)

	return transfer
}

// create saves the transfer in a transaction of its own, and commits it.
func create(t *testing.T, repo *postgres.TransferRepository, pool *pgxpool.Pool, transfer *entity.Transfer) {
	t.Helper()

	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, repo.Create(ctx, tx, transfer))
	require.NoError(t, tx.Commit(ctx))
}

func TestCreateAndFind_RoundTrip(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	transfer := newTransfer(t)

	create(t, repo, pool, transfer)

	found, err := repo.FindByID(context.Background(), transfer.ID)

	require.NoError(t, err)
	require.NotNil(t, found)
	assert.Equal(t, transfer, found)
}

func TestCreateAndFind_KeepsTheWholeTimeline(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	transfer := newTransfer(t)

	require.NoError(t, transfer.TransitionTo(entity.TransferFraudApproved, "", now.Add(time.Second)))
	require.NoError(t, transfer.TransitionTo(entity.TransferDebited, "", now.Add(2*time.Second)))
	require.NoError(t, transfer.TransitionTo(entity.TransferCompensating, "destination account is blocked", now.Add(3*time.Second)))

	create(t, repo, pool, transfer)

	found, err := repo.FindByID(context.Background(), transfer.ID)

	require.NoError(t, err)
	require.NotNil(t, found)
	assert.Equal(t, entity.TransferCompensating, found.Status)
	assert.Equal(t, "destination account is blocked", found.FailureReason)
	assert.Equal(t, 4, found.Version)

	// In the order they happened, with the reason of the failure
	assert.Equal(t, transfer.Transitions, found.Transitions)
	assert.Equal(t, entity.Transition{
		From: entity.TransferDebited, To: entity.TransferCompensating,
		Reason: "destination account is blocked", At: now.Add(3 * time.Second),
	}, found.Transitions[3])
}

func TestFindByID_NotFound(t *testing.T) {
	t.Parallel()

	// Nothing is written, so the cases read the same empty database
	repo, _ := newRepository(t)

	tests := []struct {
		name string
		id   string
	}{
		{name: "transfer that does not exist", id: uuid.NewString()},
		{name: "empty id", id: ""},
		{name: "id that is a number", id: "42"},
		{name: "id that is not a UUID", id: "not-a-uuid"},
		{name: "id one character short of a UUID", id: "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e9"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			found, err := repo.FindByID(context.Background(), tt.id)

			require.NoError(t, err)
			assert.Nil(t, found)
		})
	}
}

func TestCreate_NothingIsVisibleUntilTheTransactionCommits(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	ctx := context.Background()
	transfer := newTransfer(t)

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, repo.Create(ctx, tx, transfer))

	found, err := repo.FindByID(ctx, transfer.ID)
	require.NoError(t, err)
	assert.Nil(t, found, "Another connection does not see an uncommitted transfer")

	require.NoError(t, tx.Rollback(ctx))

	found, err = repo.FindByID(ctx, transfer.ID)
	require.NoError(t, err)
	assert.Nil(t, found, "A rolled back transfer is gone, with its timeline")

	var transitions int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM transfer_transitions").Scan(&transitions))
	assert.Zero(t, transitions)
}

func TestCreate_RejectsTheSameTransferTwice(t *testing.T) {
	t.Parallel()

	repo, pool := newRepository(t)
	ctx := context.Background()
	transfer := newTransfer(t)

	create(t, repo, pool, transfer)

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	assert.Error(t, repo.Create(ctx, tx, transfer))
}

// The table refuses what the application never writes, as a last defence.
func TestSchema_RefusesImpossibleTransfers(t *testing.T) {
	t.Parallel()

	// Every statement is refused, and rolled back if it is not, so the cases share the database
	_, pool := newRepository(t)

	const (
		insertTransfer = `INSERT INTO transfers (id, source_account_id, destination_account_id, amount, currency, status, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, now(), now())`
		insertTransition = "INSERT INTO transfer_transitions (transfer_id, to_status, occurred_at) VALUES ($1, 'REQUESTED', now())"
	)

	tests := []struct {
		name      string
		statement string
		args      []any
	}{
		{name: "zero amount", statement: insertTransfer, args: []any{uuid.NewString(), "a", "b", 0, "BRL", "REQUESTED"}},
		{name: "negative amount", statement: insertTransfer, args: []any{uuid.NewString(), "a", "b", -5, "BRL", "REQUESTED"}},
		{name: "lowercase currency", statement: insertTransfer, args: []any{uuid.NewString(), "a", "b", 5, "brl", "REQUESTED"}},
		{name: "unknown status", statement: insertTransfer, args: []any{uuid.NewString(), "a", "b", 5, "BRL", "PAID"}},
		{name: "same account", statement: insertTransfer, args: []any{uuid.NewString(), "a", "a", 5, "BRL", "REQUESTED"}},
		// A transition needs a transfer
		{name: "transition without a transfer", statement: insertTransition, args: []any{uuid.NewString()}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()

			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()

			_, err = tx.Exec(ctx, tt.statement, tt.args...)

			assert.Error(t, err)
		})
	}
}
