package outbox_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// outboxMigration is the migration the services apply, so the tests run against the real schema.
const outboxMigration = "../../services/transfer-service/migrations/00001_create_outbox.sql"

// fakePublisher records what the relay publishes, and can fail or be slow on demand.
type fakePublisher struct {
	mu       sync.Mutex
	messages []messaging.Message
	err      error
	delay    time.Duration

	// rejected holds the keys the broker refuses, while it accepts the rest of the batch.
	rejected map[string]error

	// afterPublish runs once the messages were accepted, before Publish returns.
	afterPublish func()
}

func (p *fakePublisher) Publish(_ context.Context, messages ...messaging.Message) error {
	time.Sleep(p.delay)

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.err != nil {
		return p.err
	}
	failed := map[int]error{}
	for position, message := range messages {
		if err, rejected := p.rejected[message.Key]; rejected {
			failed[position] = err
			continue
		}
		p.messages = append(p.messages, message)
	}

	if p.afterPublish != nil {
		p.afterPublish()
	}

	if len(failed) > 0 {
		return &messaging.PublishError{Failed: failed}
	}

	return nil
}

func (p *fakePublisher) failWith(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.err = err
}

func (p *fakePublisher) reject(key string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.rejected = map[string]error{key: err}
}

func (p *fakePublisher) acceptAll() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.rejected = nil
}

func (p *fakePublisher) published() []messaging.Message {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]messaging.Message(nil), p.messages...)
}

func (p *fakePublisher) publishedIDs() []string {
	messages := p.published()

	ids := make([]string, 0, len(messages))
	for _, message := range messages {
		ids = append(ids, message.Headers[events.HeaderEventID])
	}

	return ids
}

func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	pool := testutil.NewPostgresPool(t)

	testutil.ApplyMigrations(t, pool, outboxMigration)

	return pool
}

func newEnvelope(t *testing.T, aggregateID string) *events.Envelope {
	t.Helper()

	envelope, err := events.New(
		events.Metadata{AggregateID: aggregateID, CorrelationID: "req-123", SagaID: aggregateID},
		&transferv1.TransferRequested{
			TransferId:           aggregateID,
			SourceAccountId:      "acc-source",
			DestinationAccountId: "acc-destination",
			Amount:               1500,
			Currency:             "BRL",
		},
	)
	require.NoError(t, err)

	return envelope
}

// addEvent stores an event in its own committed transaction and returns its id.
func addEvent(t *testing.T, pool *pgxpool.Pool, aggregateType, aggregateID string) string {
	t.Helper()

	ctx := context.Background()
	envelope := newEnvelope(t, aggregateID)

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, outbox.Add(ctx, tx, aggregateType, envelope))
	require.NoError(t, tx.Commit(ctx))

	return envelope.EventID
}

func countEvents(t *testing.T, pool *pgxpool.Pool, where string) int {
	t.Helper()

	var count int
	require.NoError(t, pool.QueryRow(context.Background(), "SELECT count(*) FROM outbox WHERE "+where).Scan(&count))

	return count
}

func TestAdd_StoresEventWhenTransactionCommits(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx := context.Background()
	envelope := newEnvelope(t, "transfer-1")

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, outbox.Add(ctx, tx, "transfer", envelope))

	// Nothing is visible outside the transaction until it commits
	assert.Zero(t, countEvents(t, pool, "true"))

	require.NoError(t, tx.Commit(ctx))

	var (
		aggregateType, aggregateID, eventType string
		payload                               []byte
		headers                               map[string]string
		createdAt                             time.Time
		publishedAt                           *time.Time
	)
	err = pool.QueryRow(ctx, `
		SELECT aggregate_type, aggregate_id, event_type, payload, headers, created_at, published_at
		FROM outbox WHERE id = $1`, envelope.EventID).
		Scan(&aggregateType, &aggregateID, &eventType, &payload, &headers, &createdAt, &publishedAt)
	require.NoError(t, err)

	assert.Equal(t, "transfer", aggregateType)
	assert.Equal(t, "transfer-1", aggregateID)
	assert.Equal(t, "TransferRequested", eventType)
	assert.Equal(t, map[string]string{
		events.HeaderEventID:       envelope.EventID,
		events.HeaderEventType:     "TransferRequested",
		events.HeaderCorrelationID: "req-123",
	}, headers)
	assert.WithinDuration(t, time.Now(), createdAt, time.Minute)
	assert.Nil(t, publishedAt)

	// The payload is the whole envelope, exactly what consumers receive
	expected, err := json.Marshal(envelope)
	require.NoError(t, err)
	assert.JSONEq(t, string(expected), string(payload))

	stored, err := events.Parse(payload)
	require.NoError(t, err)
	assert.Equal(t, envelope.EventID, stored.EventID)
}

func TestAdd_DiscardsEventWhenTransactionRollsBack(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, outbox.Add(ctx, tx, "transfer", newEnvelope(t, "transfer-1")))
	require.NoError(t, tx.Rollback(ctx))

	assert.Zero(t, countEvents(t, pool, "true"))
}

func TestAdd_RejectsDuplicateEvent(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx := context.Background()
	envelope := newEnvelope(t, "transfer-1")

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	require.NoError(t, outbox.Add(ctx, tx, "transfer", envelope))

	assert.Error(t, outbox.Add(ctx, tx, "transfer", envelope))
}

func TestAdd_InvalidEvent(t *testing.T) {
	t.Parallel()

	incomplete := newEnvelope(t, "transfer-1")
	incomplete.EventID = ""

	tests := []struct {
		name          string
		aggregateType string
		envelope      *events.Envelope
	}{
		{name: "missing aggregate type", aggregateType: "", envelope: newEnvelope(t, "transfer-1")},
		{name: "missing envelope", aggregateType: "transfer", envelope: nil},
		{name: "incomplete envelope", aggregateType: "transfer", envelope: incomplete},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The event is rejected before the transaction is used
			err := outbox.Add(context.Background(), nil, tt.aggregateType, tt.envelope)

			assert.ErrorIs(t, err, outbox.ErrInvalidEvent)
		})
	}
}
