package app_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/app"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/guttosm/x-wallet/services/transfer-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const fixtureTransferID = "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17"

// deadLetters stands in for Kafka, to see what is sent to the dead-letter topics.
type deadLetters struct {
	mu       sync.Mutex
	messages []messaging.Message
}

func (d *deadLetters) Publish(_ context.Context, messages ...messaging.Message) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.messages = append(d.messages, messages...)

	return nil
}

func (d *deadLetters) sent() []messaging.Message {
	d.mu.Lock()
	defer d.mu.Unlock()

	return append([]messaging.Message(nil), d.messages...)
}

// flakyService fails ApplyEvent a number of times, like a database that is briefly unavailable.
type flakyService struct {
	service.TransferService

	failures int
	calls    int
}

func (f *flakyService) ApplyEvent(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	f.calls++
	if f.calls <= f.failures {
		return errors.New("connection reset by peer")
	}

	return f.TransferService.ApplyEvent(ctx, tx, envelope)
}

type sagaEnv struct {
	t       *testing.T
	pool    *pgxpool.Pool
	repo    service.TransferRepository
	service service.TransferService
	dlq     *deadLetters
	policy  retry.Policy
}

func newSagaEnv(t *testing.T) *sagaEnv {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	repo := postgres.NewTransferRepository(pool)

	transfer, err := entity.NewTransfer("acc-001", "acc-002", 1500, "BRL", time.Now())
	require.NoError(t, err)
	transfer.ID = fixtureTransferID

	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, repo.Create(ctx, tx, transfer))
	require.NoError(t, tx.Commit(ctx))

	return &sagaEnv{
		t:       t,
		pool:    pool,
		repo:    repo,
		service: service.NewTransferService(repo),
		dlq:     &deadLetters{},
		policy:  retry.Policy{MaxAttempts: 4, InitialBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond, Multiplier: 2},
	}
}

func (e *sagaEnv) handler(transfers service.TransferService) messaging.Handler {
	e.t.Helper()

	handler, err := app.NewSagaHandler(e.pool, transfers, e.dlq, e.policy)
	require.NoError(e.t, err)

	return handler
}

func (e *sagaEnv) transfer() *entity.Transfer {
	e.t.Helper()

	transfer, err := e.repo.FindByID(context.Background(), fixtureTransferID)
	require.NoError(e.t, err)
	require.NotNil(e.t, transfer)

	return transfer
}

func (e *sagaEnv) processed() int {
	e.t.Helper()

	var n int
	require.NoError(e.t, e.pool.QueryRow(context.Background(), "SELECT count(*) FROM processed_messages").Scan(&n))

	return n
}

// message is what the subscriber hands over: the fixture, as it comes off the topic.
func message(t *testing.T, topic, event string) messaging.Message {
	t.Helper()

	return messaging.Message{Topic: topic, Key: fixtureTransferID, Value: contracttest.Fixture(t, event, 1)}
}

func TestConsumedTopics(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []string{"wallet.fraud.events", "wallet.ledger.events"}, app.ConsumedTopics())
}

func TestSagaHandler_AppliesTheEventsOfTheSaga(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	handle := env.handler(env.service)

	steps := []struct {
		topic, event string
		want         entity.TransferStatus
	}{
		{"wallet.fraud.events", "FraudApproved", entity.TransferFraudApproved},
		{"wallet.ledger.events", "AccountDebited", entity.TransferDebited},
		{"wallet.ledger.events", "AccountCredited", entity.TransferCompleted},
	}

	for _, step := range steps {
		require.NoError(t, handle(context.Background(), message(t, step.topic, step.event)))
		assert.Equal(t, step.want, env.transfer().Status, step.event)
	}

	assert.Equal(t, 3, env.processed())
	assert.Empty(t, env.dlq.sent())
}

func TestSagaHandler_DeliveredTwiceIsAppliedOnce(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	handle := env.handler(env.service)
	delivery := message(t, "wallet.fraud.events", "FraudApproved")

	for range 3 {
		require.NoError(t, handle(context.Background(), delivery))
	}

	transfer := env.transfer()
	assert.Equal(t, entity.TransferFraudApproved, transfer.Status)
	assert.Equal(t, 2, transfer.Version)
	assert.Equal(t, 1, env.processed(), "The event is remembered once")
}

func TestSagaHandler_ContradictoryEventIsDeadLetteredAndTheConsumerMovesOn(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	handle := env.handler(env.service)

	require.NoError(t, handle(context.Background(), message(t, "wallet.fraud.events", "FraudRejected")))
	before := env.transfer()

	// The ledger debited a transfer the fraud check rejected
	require.NoError(t, handle(context.Background(), message(t, "wallet.ledger.events", "AccountDebited")),
		"The handler succeeds: the event is set aside, not left blocking the partition")

	sent := env.dlq.sent()
	require.Len(t, sent, 1)
	assert.Equal(t, "wallet.ledger.events.dlq", sent[0].Topic)
	assert.Equal(t, fixtureTransferID, sent[0].Key)
	assert.Equal(t, messaging.DeadLetterReasonPermanent, sent[0].Headers[messaging.HeaderDeadLetterReason])
	assert.Equal(t, "1", sent[0].Headers[messaging.HeaderDeadLetterAttempts], "It is not retried")
	assert.Contains(t, sent[0].Headers[messaging.HeaderDeadLetterError], "AccountDebited")

	assert.Equal(t, before, env.transfer())
	assert.Equal(t, 1, env.processed(), "A dead-lettered event is not recorded, so it can be replayed")
}

func TestSagaHandler_MessageThatCannotBeAppliedIsDeadLettered(t *testing.T) {
	t.Parallel()

	unknownID := uuid.NewString()

	tests := []struct {
		name      string
		message   messaging.Message
		wantError string // part of the error the dead letter carries
	}{
		{
			name:      "message that is not an event",
			message:   messaging.Message{Topic: "wallet.fraud.events", Value: []byte("not json")},
			wantError: "invalid event envelope",
		},
		{
			name: "event for an unknown transfer",
			message: messaging.Message{Topic: "wallet.fraud.events", Key: unknownID, Value: []byte(`{
				"event_id": "` + uuid.NewString() + `", "type": "FraudApproved", "version": 1,
				"aggregate_id": "` + unknownID + `", "correlation_id": "req-1", "saga_id": "` + unknownID + `",
				"occurred_at": "2026-12-03T14:07:31Z", "payload": {"transfer_id": "` + unknownID + `"}
			}`)},
			wantError: "transfer not found",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSagaEnv(t)
			handle := env.handler(env.service)

			require.NoError(t, handle(context.Background(), tt.message))

			sent := env.dlq.sent()
			require.Len(t, sent, 1)
			assert.Equal(t, "wallet.fraud.events.dlq", sent[0].Topic)
			assert.Equal(t, messaging.DeadLetterReasonPermanent, sent[0].Headers[messaging.HeaderDeadLetterReason])
			assert.Contains(t, sent[0].Headers[messaging.HeaderDeadLetterError], tt.wantError)
			assert.Zero(t, env.processed())
		})
	}
}

func TestSagaHandler_FailureIsRetriedUntilThePolicyGivesUp(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		failures      int
		wantCalls     int
		wantStatus    entity.TransferStatus
		wantProcessed int
		wantAttempts  string // the attempts the dead letter reports, empty when the event is not dead-lettered
	}{
		// Two failures, then it worked
		{
			name: "brief failure is retried", failures: 2,
			wantCalls: 3, wantStatus: entity.TransferFraudApproved, wantProcessed: 1,
		},
		// The policy allows four attempts, and each failed attempt was rolled back
		{
			name: "failure that lasts is dead-lettered", failures: 1000,
			wantCalls: 4, wantStatus: entity.TransferRequested, wantProcessed: 0, wantAttempts: "4",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSagaEnv(t)
			flaky := &flakyService{TransferService: env.service, failures: tt.failures}
			handle := env.handler(flaky)

			require.NoError(t, handle(context.Background(), message(t, "wallet.fraud.events", "FraudApproved")))

			assert.Equal(t, tt.wantCalls, flaky.calls)
			assert.Equal(t, tt.wantStatus, env.transfer().Status)
			assert.Equal(t, tt.wantProcessed, env.processed())

			sent := env.dlq.sent()
			if tt.wantAttempts == "" {
				assert.Empty(t, sent)
				return
			}

			require.Len(t, sent, 1)
			assert.Equal(t, messaging.DeadLetterReasonRetriesExhausted, sent[0].Headers[messaging.HeaderDeadLetterReason])
			assert.Equal(t, tt.wantAttempts, sent[0].Headers[messaging.HeaderDeadLetterAttempts])
		})
	}
}
