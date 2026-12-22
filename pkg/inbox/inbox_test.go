package inbox_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// inboxMigration is the migration the services apply, so the tests run against the real schema.
const inboxMigration = "../../services/transfer-service/migrations/00002_create_processed_messages.sql"

const consumer = "transfer-service.fraud-events"

var errEffectFailed = errors.New("effect failed")

// newPool returns a database with processed_messages and a table the effects are written to.
func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	pool := testutil.NewPostgresPool(t)
	testutil.ApplyMigrations(t, pool, inboxMigration)

	_, err := pool.Exec(context.Background(), "CREATE TABLE effects (event_id TEXT NOT NULL)")
	require.NoError(t, err)

	return pool
}

// recordEffect is what a consumer does for an event: it changes its own state.
func recordEffect(eventID string) inbox.Func {
	return func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO effects (event_id) VALUES ($1)", eventID)
		return err
	}
}

func count(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()

	var n int
	require.NoError(t, pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n))

	return n
}

// captureLogs sends the default logger to a buffer until the test ends.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	var buffer bytes.Buffer

	previous := slog.Default()
	slog.SetDefault(logger.New(&buffer, "test"))
	t.Cleanup(func() { slog.SetDefault(previous) })

	return &buffer
}

func TestProcess_AppliesEffectsAndRecordsTheEvent(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	eventID := uuid.NewString()

	processed, err := inbox.Process(context.Background(), pool, consumer, eventID, recordEffect(eventID))

	require.NoError(t, err)
	assert.True(t, processed)
	assert.Equal(t, 1, count(t, pool, "effects"))

	var storedConsumer, storedEventID string
	var processedAt time.Time
	require.NoError(t, pool.QueryRow(context.Background(),
		"SELECT consumer, event_id::text, processed_at FROM processed_messages").
		Scan(&storedConsumer, &storedEventID, &processedAt))
	assert.Equal(t, consumer, storedConsumer)
	assert.Equal(t, eventID, storedEventID)
	assert.WithinDuration(t, time.Now(), processedAt, time.Minute)
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestProcess_IgnoresDuplicatesAndNotesThem(t *testing.T) {
	pool := newPool(t)
	logs := captureLogs(t)
	eventID := uuid.NewString()

	for offset := range int64(3) {
		// What the subscriber does around the handler of each message
		delivery := messaging.NewDelivery("wallet.transfer.events", 0, offset, consumer, eventID, "TransferRequested")
		ctx := messaging.WithDelivery(context.Background(), delivery)

		_, err := inbox.Process(ctx, pool, consumer, eventID, recordEffect(eventID))
		require.NoError(t, err)

		delivery.Log(ctx, time.Millisecond, err)
	}

	assert.Equal(t, 1, count(t, pool, "effects"), "The effects of a duplicate must not be applied")
	assert.Equal(t, 1, count(t, pool, "processed_messages"))

	// One entry for each message: the one that was handled and the two duplicates
	var entries []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
		var entry map[string]any
		require.NoError(t, json.Unmarshal(line, &entry))
		entries = append(entries, entry)
	}

	require.Len(t, entries, 3)
	for i, outcome := range []string{"handled", "duplicate", "duplicate"} {
		assert.Equal(t, outcome, entries[i]["outcome"])
		assert.Equal(t, consumer, entries[i]["messaging.consumer_group"])
		assert.Equal(t, eventID, entries[i]["event_id"])
	}
}

func TestProcess_DuplicateDoesNotRunTheEffects(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	eventID := uuid.NewString()

	_, err := inbox.Process(context.Background(), pool, consumer, eventID, recordEffect(eventID))
	require.NoError(t, err)

	processed, err := inbox.Process(context.Background(), pool, consumer, eventID, func(context.Context, pgx.Tx) error {
		t.Error("The effects of a duplicate must not run")
		return nil
	})

	require.NoError(t, err)
	assert.False(t, processed)
}

func TestProcess_FailureRollsBackAndAllowsRetry(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	eventID := uuid.NewString()

	// The effect is written, then the handler fails
	processed, err := inbox.Process(context.Background(), pool, consumer, eventID,
		func(ctx context.Context, tx pgx.Tx) error {
			require.NoError(t, recordEffect(eventID)(ctx, tx))
			return errEffectFailed
		})

	assert.ErrorIs(t, err, errEffectFailed)
	assert.False(t, processed)
	assert.Zero(t, count(t, pool, "effects"))
	assert.Zero(t, count(t, pool, "processed_messages"), "A failed event must not be recorded")

	// The redelivery is handled normally
	processed, err = inbox.Process(context.Background(), pool, consumer, eventID, recordEffect(eventID))

	require.NoError(t, err)
	assert.True(t, processed)
	assert.Equal(t, 1, count(t, pool, "effects"))
}

func TestProcess_ConsumersDeduplicateIndependently(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	eventID := uuid.NewString()

	for _, name := range []string{"ledger-service.transfer-events", "fraud-service.transfer-events"} {
		processed, err := inbox.Process(context.Background(), pool, name, eventID, recordEffect(eventID))

		require.NoError(t, err)
		assert.True(t, processed, name)
	}

	assert.Equal(t, 2, count(t, pool, "effects"))
}

func TestProcess_ConcurrentDeliveriesApplyTheEffectsOnce(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	eventID := uuid.NewString()

	const replicas = 8

	var (
		wg        sync.WaitGroup
		ran       atomic.Int32
		processed = make([]bool, replicas)
		errs      = make([]error, replicas)
	)

	for i := range replicas {
		wg.Add(1)
		go func() {
			defer wg.Done()

			processed[i], errs[i] = inbox.Process(context.Background(), pool, consumer, eventID,
				func(ctx context.Context, tx pgx.Tx) error {
					ran.Add(1)
					time.Sleep(50 * time.Millisecond) // keeps the transactions overlapping
					return recordEffect(eventID)(ctx, tx)
				})
		}()
	}
	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}

	assert.EqualValues(t, 1, ran.Load())
	assert.Equal(t, 1, count(t, pool, "effects"))

	winners := 0
	for _, ok := range processed {
		if ok {
			winners++
		}
	}
	assert.Equal(t, 1, winners)
}

func TestProcess_ConcurrentDeliveryTakesOverWhenTheFirstFails(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	eventID := uuid.NewString()

	started := make(chan struct{})
	release := make(chan struct{})

	var (
		wg              sync.WaitGroup
		firstErr        error
		secondProcessed bool
		secondErr       error
	)

	wg.Add(2)

	go func() {
		defer wg.Done()

		_, firstErr = inbox.Process(context.Background(), pool, consumer, eventID,
			func(context.Context, pgx.Tx) error {
				close(started)
				<-release
				return errEffectFailed
			})
	}()

	// The second delivery arrives while the first is still in its transaction
	<-started

	go func() {
		defer wg.Done()

		secondProcessed, secondErr = inbox.Process(context.Background(), pool, consumer, eventID,
			recordEffect(eventID))
	}()

	// The first one is released once the second is waiting for its transaction to end
	require.Eventually(t, func() bool {
		var waiting int
		err := pool.QueryRow(context.Background(), `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)

		return err == nil && waiting == 1
	}, 10*time.Second, 10*time.Millisecond)
	close(release)
	wg.Wait()

	// The first one gave up, so the event was not handled and the second one does it
	assert.ErrorIs(t, firstErr, errEffectFailed)
	require.NoError(t, secondErr)
	assert.True(t, secondProcessed)
	assert.Equal(t, 1, count(t, pool, "effects"))
}

func TestProcess_InvalidArguments(t *testing.T) {
	t.Parallel()

	noop := func(context.Context, pgx.Tx) error { return nil }

	tests := []struct {
		name     string
		consumer string
		eventID  string
		fn       inbox.Func
	}{
		{name: "missing consumer", consumer: "", eventID: uuid.NewString(), fn: noop},
		{name: "event id is not a UUID", consumer: consumer, eventID: "not-a-uuid", fn: noop},
		{name: "missing function", consumer: consumer, eventID: uuid.NewString(), fn: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The arguments are rejected before the database is used
			processed, err := inbox.Process(context.Background(), nil, tt.consumer, tt.eventID, tt.fn)

			assert.ErrorIs(t, err, inbox.ErrInvalidMessage)
			assert.False(t, processed)
		})
	}
}

func newMessage(t *testing.T) (messaging.Message, *events.Envelope) {
	t.Helper()

	envelope, err := events.New(
		events.Metadata{AggregateID: "transfer-1", CorrelationID: "req-123", SagaID: "saga-1"},
		&transferv1.TransferRequested{
			TransferId:           "transfer-1",
			SourceAccountId:      "acc-source",
			DestinationAccountId: "acc-destination",
			Amount:               1500,
			Currency:             "BRL",
		},
	)
	require.NoError(t, err)

	value, err := json.Marshal(envelope)
	require.NoError(t, err)

	return messaging.Message{Topic: "wallet.transfer.events", Key: "transfer-1", Value: value}, envelope
}

func TestHandler_HandlesAMessageOnceHoweverOftenItIsDelivered(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	message, sent := newMessage(t)

	var (
		received    []*events.Envelope
		correlation []string
		saga        []string
	)

	handler := inbox.Handler(pool, consumer, func(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
		received = append(received, envelope)
		correlation = append(correlation, logger.CorrelationID(ctx))
		saga = append(saga, logger.SagaID(ctx))

		return recordEffect(envelope.EventID)(ctx, tx)
	})

	for range 3 {
		require.NoError(t, handler(context.Background(), message))
	}

	require.Len(t, received, 1)
	assert.Equal(t, sent.EventID, received[0].EventID)
	assert.Equal(t, "TransferRequested", received[0].Type)

	var payload transferv1.TransferRequested
	require.NoError(t, received[0].DecodePayload(&payload))
	assert.EqualValues(t, 1500, payload.GetAmount())

	// The logs written by the effects carry the ids of the flow
	assert.Equal(t, []string{"req-123"}, correlation)
	assert.Equal(t, []string{"saga-1"}, saga)

	assert.Equal(t, 1, count(t, pool, "effects"))
	assert.Equal(t, 1, count(t, pool, "processed_messages"))
}

func TestHandler_FailureLeavesTheMessageForRedelivery(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	message, _ := newMessage(t)

	fail := true
	handler := inbox.Handler(pool, consumer, func(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
		if fail {
			return errEffectFailed
		}

		return recordEffect(envelope.EventID)(ctx, tx)
	})

	assert.ErrorIs(t, handler(context.Background(), message), errEffectFailed)
	assert.Zero(t, count(t, pool, "processed_messages"))

	fail = false

	require.NoError(t, handler(context.Background(), message))
	assert.Equal(t, 1, count(t, pool, "effects"))
}

func TestHandler_RejectsABodyThatIsNotAnEnvelope(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
	}{
		{name: "not JSON", body: "not json"},
		{name: "incomplete envelope", body: `{"type":"TransferRequested"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pool := newPool(t)

			handler := inbox.Handler(pool, consumer, func(context.Context, pgx.Tx, *events.Envelope) error {
				t.Error("The handler must not run for an invalid message")
				return nil
			})

			err := handler(context.Background(), messaging.Message{Topic: "wallet.transfer.events", Value: []byte(tt.body)})

			assert.ErrorIs(t, err, events.ErrInvalidEnvelope)
			assert.Zero(t, count(t, pool, "processed_messages"))
		})
	}
}

// recordingPublisher stands in for the broker, to see what is dead-lettered.
type recordingPublisher struct {
	mu       sync.Mutex
	messages []messaging.Message
}

func (p *recordingPublisher) Publish(_ context.Context, messages ...messaging.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.messages = append(p.messages, messages...)

	return nil
}

func newRetryingHandler(t *testing.T, next messaging.Handler, dlq messaging.Publisher) messaging.Handler {
	t.Helper()

	handler, err := retry.Handler(next, dlq, retry.Policy{
		MaxAttempts:    4,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
		Multiplier:     2,
	})
	require.NoError(t, err)

	return handler
}

func TestHandler_WithRetry_TemporaryFailureIsRetriedAndRecordedOnce(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	message, _ := newMessage(t)
	dlq := &recordingPublisher{}

	attempts := 0
	handler := newRetryingHandler(t,
		inbox.Handler(pool, consumer, func(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
			attempts++

			// The effect is written before the failure, and must not survive it
			if err := recordEffect(envelope.EventID)(ctx, tx); err != nil {
				return err
			}

			if attempts < 3 {
				return errEffectFailed
			}

			return nil
		}), dlq)

	require.NoError(t, handler(context.Background(), message))

	assert.Equal(t, 3, attempts)
	assert.Equal(t, 1, count(t, pool, "effects"), "The effects of the failed attempts are rolled back")
	assert.Equal(t, 1, count(t, pool, "processed_messages"))
	assert.Empty(t, dlq.messages)
}

func TestHandler_WithRetry_InvalidMessageIsDeadLetteredNotRecorded(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	dlq := &recordingPublisher{}

	handler := newRetryingHandler(t,
		inbox.Handler(pool, consumer, func(context.Context, pgx.Tx, *events.Envelope) error {
			t.Error("The handler must not run for an invalid message")
			return nil
		}), dlq)

	message := messaging.Message{Topic: "wallet.transfer.events", Key: "transfer-1", Value: []byte("not json")}

	require.NoError(t, handler(context.Background(), message))

	require.Len(t, dlq.messages, 1)
	assert.Equal(t, "wallet.transfer.events.dlq", dlq.messages[0].Topic)
	assert.Equal(t, messaging.DeadLetterReasonPermanent, dlq.messages[0].Headers[messaging.HeaderDeadLetterReason])
	assert.Equal(t, "1", dlq.messages[0].Headers[messaging.HeaderDeadLetterAttempts], "It is not retried")
	assert.Zero(t, count(t, pool, "processed_messages"))
}

func TestDeleteProcessed(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx := context.Background()

	old, recent := uuid.NewString(), uuid.NewString()
	for _, eventID := range []string{old, recent} {
		_, err := inbox.Process(ctx, pool, "ledger-service", eventID, recordEffect(eventID))
		require.NoError(t, err)
	}

	_, err := pool.Exec(ctx, "UPDATE processed_messages SET processed_at = $1 WHERE event_id = $2",
		time.Now().Add(-2*inbox.Retention), old)
	require.NoError(t, err)

	deleted, err := inbox.DeleteProcessed(ctx, pool)

	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)

	applied, err := inbox.Process(ctx, pool, "ledger-service", recent, recordEffect(recent))
	require.NoError(t, err)
	assert.False(t, applied, "A recent event is still recognised")
}
