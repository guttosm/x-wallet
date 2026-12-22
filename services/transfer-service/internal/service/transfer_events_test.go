package service_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/guttosm/x-wallet/services/transfer-service/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fixtureTransferID is the transfer every fixture of the saga is about.
const fixtureTransferID = "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17"

type sagaEnv struct {
	t    *testing.T
	svc  service.TransferService
	repo *postgres.TransferRepository
	pool *pgxpool.Pool
}

// newSagaEnv has a REQUESTED transfer with the id the fixtures are about.
func newSagaEnv(t *testing.T) *sagaEnv {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	repo := postgres.NewTransferRepository(pool)
	env := &sagaEnv{t: t, svc: service.NewTransferService(repo), repo: repo, pool: pool}

	transfer, err := entity.NewTransfer("acc-001", "acc-002", 1500, "BRL", transferTime())
	require.NoError(t, err)
	transfer.ID = fixtureTransferID

	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, repo.Create(ctx, tx, transfer))
	require.NoError(t, tx.Commit(ctx))

	return env
}

// apply handles the event in a transaction of its own, as the inbox does, and commits it unless it fails.
func (e *sagaEnv) apply(document []byte) error {
	e.t.Helper()

	envelope, err := events.Parse(document)
	require.NoError(e.t, err)

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(e.t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	if err := e.svc.ApplyEvent(ctx, tx, envelope); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// applyFixtures applies the fixtures in order, and expects every one to succeed.
func (e *sagaEnv) applyFixtures(names ...string) {
	e.t.Helper()

	for _, name := range names {
		require.NoError(e.t, e.apply(contracttest.Fixture(e.t, name, 1)), name)
	}
}

func (e *sagaEnv) transfer() *entity.Transfer {
	e.t.Helper()

	transfer, err := e.repo.FindByID(context.Background(), fixtureTransferID)
	require.NoError(e.t, err)
	require.NotNil(e.t, transfer)

	return transfer
}

func statuses(transfer *entity.Transfer) []entity.TransferStatus {
	var visited []entity.TransferStatus
	for _, transition := range transfer.Transitions {
		visited = append(visited, transition.To)
	}

	return visited
}

// withFields returns a fixture with fields of the envelope replaced.
func withFields(t *testing.T, document []byte, fields map[string]string) []byte {
	t.Helper()

	var parsed map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(document, &parsed))

	for name, value := range fields {
		parsed[name] = json.RawMessage(value)
	}

	out, err := json.Marshal(parsed)
	require.NoError(t, err)

	return out
}

// The consumer is tested against the fixtures every producer is held to.
func TestApplyEvent_FollowsTheSagaOfEveryOutcome(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		fixtures   []string
		wantStatus entity.TransferStatus
		wantReason string
		wantSteps  []entity.TransferStatus
	}{
		{
			name:       "completed",
			fixtures:   []string{"FraudApproved", "AccountDebited", "AccountCredited"},
			wantStatus: entity.TransferCompleted,
			wantSteps: []entity.TransferStatus{
				entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompleted,
			},
		},
		{
			name:       "rejected by the fraud check",
			fixtures:   []string{"FraudRejected"},
			wantStatus: entity.TransferRejected,
			wantReason: "daily limit exceeded",
			wantSteps:  []entity.TransferStatus{entity.TransferRequested, entity.TransferRejected},
		},
		{
			name:       "rejected for lack of funds",
			fixtures:   []string{"FraudApproved", "InsufficientFunds"},
			wantStatus: entity.TransferRejected,
			wantReason: "insufficient funds",
			wantSteps:  []entity.TransferStatus{entity.TransferRequested, entity.TransferFraudApproved, entity.TransferRejected},
		},
		{
			name:       "reversed after a credit that failed",
			fixtures:   []string{"FraudApproved", "AccountDebited", "CreditFailed", "DebitReversed"},
			wantStatus: entity.TransferReversed,
			wantReason: "destination account is blocked",
			wantSteps: []entity.TransferStatus{
				entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited,
				entity.TransferCompensating, entity.TransferReversed,
			},
		},
		{
			name:       "waiting for the reversal",
			fixtures:   []string{"FraudApproved", "AccountDebited", "CreditFailed"},
			wantStatus: entity.TransferCompensating,
			wantReason: "destination account is blocked",
			wantSteps: []entity.TransferStatus{
				entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompensating,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSagaEnv(t)

			env.applyFixtures(tt.fixtures...)

			transfer := env.transfer()
			assert.Equal(t, tt.wantStatus, transfer.Status)
			assert.Equal(t, tt.wantReason, transfer.FailureReason)
			assert.Equal(t, tt.wantSteps, statuses(transfer))
			assert.Equal(t, len(tt.wantSteps), transfer.Version)
		})
	}
}

func TestApplyEvent_EventAheadOfItsPredecessorTakesTheTransferThroughIt(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)

	// The ledger's debit reaches this service before the approval of the fraud-service does
	env.applyFixtures("AccountDebited")

	transfer := env.transfer()
	assert.Equal(t, entity.TransferDebited, transfer.Status)
	assert.Equal(t, []entity.TransferStatus{entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited}, statuses(transfer))

	// The approval arrives late, and finds the transfer past it
	version := transfer.Version

	env.applyFixtures("FraudApproved")

	late := env.transfer()
	assert.Equal(t, entity.TransferDebited, late.Status)
	assert.Equal(t, version, late.Version, "A late event does not change the transfer")
	assert.Equal(t, transfer.Transitions, late.Transitions)

	// And the saga goes on from where it is
	env.applyFixtures("AccountCredited")
	assert.Equal(t, entity.TransferCompleted, env.transfer().Status)
}

func TestApplyEvent_RepeatedEventChangesNothing(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)

	env.applyFixtures("FraudApproved", "FraudApproved", "FraudApproved")

	transfer := env.transfer()
	assert.Equal(t, entity.TransferFraudApproved, transfer.Status)
	assert.Equal(t, 2, transfer.Version)
}

func TestApplyEvent_ReasonOfARejection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		payload    string
		wantReason string
	}{
		{
			name:       "uses the reason of the event",
			payload:    `{"transfer_id":"` + fixtureTransferID + `","reason":"velocity limit: 5 transfers in 10 minutes"}`,
			wantReason: "velocity limit: 5 transfers in 10 minutes",
		},
		// A failure with no reason is still recorded as one, since the state machine wants a reason for it
		{
			name:       "failure without a reason gets a default one",
			payload:    `{"transfer_id":"` + fixtureTransferID + `"}`,
			wantReason: "rejected by the fraud check",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSagaEnv(t)

			rejection := withFields(t, contracttest.Fixture(t, "FraudRejected", 1), map[string]string{"payload": tt.payload})

			require.NoError(t, env.apply(rejection))

			transfer := env.transfer()
			assert.Equal(t, entity.TransferRejected, transfer.Status)
			assert.Equal(t, tt.wantReason, transfer.FailureReason)
		})
	}
}

func TestApplyEvent_ContradictoryEventIsPermanentAndChangesNothing(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)

	env.applyFixtures("FraudRejected")
	before := env.transfer()

	// A debit for a transfer the fraud check rejected cannot be right: someone must look at it
	err := env.apply(contracttest.Fixture(t, "AccountDebited", 1))

	require.ErrorIs(t, err, entity.ErrInvalidTransition)
	assert.True(t, retry.IsPermanent(err), "Trying again cannot fix it")
	assert.Equal(t, before, env.transfer())
}

func TestApplyEvent_UnknownTransferIsPermanent(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)

	other := withFields(t, contracttest.Fixture(t, "FraudApproved", 1), map[string]string{
		"aggregate_id": `"` + uuid.NewString() + `"`,
		"payload":      `{"transfer_id":"` + uuid.NewString() + `"}`,
	})

	// The ids of the envelope and of the payload differ from each other as well, so use the same one
	id := uuid.NewString()
	other = withFields(t, other, map[string]string{
		"aggregate_id": `"` + id + `"`,
		"payload":      `{"transfer_id":"` + id + `"}`,
	})

	err := env.apply(other)

	require.ErrorIs(t, err, service.ErrTransferNotFound)
	assert.True(t, retry.IsPermanent(err))
}

func TestApplyEvent_InvalidEventsArePermanent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		fields  map[string]string // the fields of the FraudApproved fixture that are replaced
		wantErr error
	}{
		{
			name:    "version this service does not read",
			fields:  map[string]string{"version": "2"},
			wantErr: service.ErrUnsupportedEventVersion,
		},
		{
			name:   "payload that does not match the schema",
			fields: map[string]string{"payload": `{"transfer_id":42}`},
		},
		{
			name:    "payload about another transfer than the envelope",
			fields:  map[string]string{"payload": `{"transfer_id":"` + uuid.NewString() + `"}`},
			wantErr: service.ErrEventMismatch,
		},
		{
			name:    "payload with no transfer",
			fields:  map[string]string{"payload": `{}`},
			wantErr: service.ErrEventMismatch,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSagaEnv(t)
			before := env.transfer()

			err := env.apply(withFields(t, contracttest.Fixture(t, "FraudApproved", 1), tt.fields))

			require.Error(t, err)
			assert.True(t, retry.IsPermanent(err), "A message that is wrong stays wrong")

			if tt.wantErr != nil {
				assert.ErrorIs(t, err, tt.wantErr)
			}

			assert.Equal(t, before, env.transfer())
		})
	}
}

// A topic carries more than one consumer cares about. Skipping what is not for it is not a failure.
func TestApplyEvent_IgnoresEventsItDoesNotHandle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		fixture string
		fields  map[string]string // the fields of the fixture that are replaced, if any
	}{
		// Not an event this service handles, even though it is a valid envelope
		{
			name:    "event of another kind",
			fixture: "FraudApproved",
			fields:  map[string]string{"type": `"AccountOpened"`, "payload": `{"account_id":"acc-001"}`},
		},
		// Not even an event of the saga that is handled here: this service publishes it
		{
			name:    "event this service publishes",
			fixture: "TransferRequested",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSagaEnv(t)
			before := env.transfer()

			require.NoError(t, env.apply(withFields(t, contracttest.Fixture(t, tt.fixture, 1), tt.fields)))

			assert.Equal(t, before, env.transfer())
		})
	}
}

func TestApplyEvent_RollsBackWithTheTransaction(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	ctx := context.Background()

	envelope, err := events.Parse(contracttest.Fixture(t, "FraudApproved", 1))
	require.NoError(t, err)

	tx, err := env.pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, env.svc.ApplyEvent(ctx, tx, envelope))

	// The inbox gives up on the event, for instance because the commit failed: nothing stays
	require.NoError(t, tx.Rollback(ctx))

	assert.Equal(t, entity.TransferRequested, env.transfer().Status)
}

func TestApplyEvent_ConcurrentEventsForOneTransferAreAppliedInTurn(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)

	// Two replicas get the events of the same transfer at the same time, from two topics
	documents := [][]byte{
		contracttest.Fixture(t, "FraudApproved", 1),
		contracttest.Fixture(t, "AccountDebited", 1),
	}

	errs := make(chan error, len(documents))

	for _, document := range documents {
		go func() { errs <- env.apply(document) }()
	}

	for range documents {
		require.NoError(t, <-errs)
	}

	transfer := env.transfer()
	assert.Equal(t, entity.TransferDebited, transfer.Status)

	// Whichever came first, the timeline has each state once and is a path of the saga
	assert.Equal(t, []entity.TransferStatus{entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited}, statuses(transfer))
	assert.Equal(t, 3, transfer.Version)
}

func transferTime() time.Time {
	return time.Date(2026, 12, 3, 14, 7, 31, 0, time.UTC)
}
