package integration_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/messaging/kafka"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The migrations the services apply, so the tests run against the real schema.
const (
	outboxMigration = "../../services/transfer-service/migrations/00001_create_outbox.sql"
	inboxMigration  = "../../services/transfer-service/migrations/00002_create_processed_messages.sql"
)

const (
	// How long a test waits for events to get through PostgreSQL and Kafka before giving up
	waitTimeout = 60 * time.Second
	waitTick    = 50 * time.Millisecond

	// How long a consumer that stopped waits before it starts again
	restartDelay = 100 * time.Millisecond

	// The retries of a failing message, kept short so the tests do not wait on them
	maxAttempts = 4
)

// newServiceDB returns the database of a service: its outbox, its inbox, and a table the
// effects of the events it consumes are written to, in the order they are applied.
func newServiceDB(t *testing.T) *pgxpool.Pool {
	t.Helper()

	pool := testutil.NewPostgresPool(t)
	testutil.ApplyMigrations(t, pool, outboxMigration, inboxMigration)

	_, err := pool.Exec(context.Background(), `CREATE TABLE effects (
		sequence     BIGSERIAL PRIMARY KEY,
		event_id     TEXT NOT NULL,
		aggregate_id TEXT NOT NULL)`)
	require.NoError(t, err)

	return pool
}

// newAggregate creates the topic of a new aggregate type, and its dead-letter topic.
//
// The aggregate type names the topic the relay publishes to, so a unique one keeps the test
// apart from the others on the broker they share.
func newAggregate(t *testing.T, brokers []string, partitions int32) (aggregateType, topic string) {
	t.Helper()

	aggregateType = "it" + uuid.NewString()[:8]
	topic = events.Topic(aggregateType)

	topics := messaging.WithDeadLetterTopics(topic)
	require.NoError(t, kafka.EnsureTopics(t.Context(), kafka.Cluster{Brokers: brokers}, partitions, topics...), "Failed to create topics")
	testutil.WaitForKafkaTopics(t, brokers, topics...)

	return aggregateType, topic
}

func newPublisher(t *testing.T, brokers []string) *kafka.Publisher {
	t.Helper()

	publisher, err := kafka.NewPublisher(kafka.Cluster{Brokers: brokers})
	require.NoError(t, err, "Failed to create publisher")
	t.Cleanup(publisher.Close)

	return publisher
}

// startRelay runs a replica of the outbox relay of a service until the test ends.
func startRelay(t *testing.T, pool *pgxpool.Pool, brokers []string) {
	t.Helper()

	// Cleanups run last in, first out: the relay stops before its publisher is closed
	publisher := newPublisher(t, brokers)
	t.Cleanup(outbox.NewRelay(pool, publisher).Start())
}

// startConsumer runs a member of a consumer group until the test ends, the way the services do:
// started again when it stops with an error.
func startConsumer(t *testing.T, brokers []string, group, topic string, handler messaging.Handler) {
	t.Helper()

	subscriber, err := kafka.NewSubscriber(kafka.Cluster{Brokers: brokers}, group, topic)
	require.NoError(t, err, "Failed to create subscriber")
	t.Cleanup(subscriber.Close)

	t.Cleanup(messaging.Consume(subscriber, handler, restartDelay))
}

// newGroup returns a consumer group no other test uses.
func newGroup() string {
	return "group-" + uuid.NewString()
}

// withRetry wraps a handler with the retry policy and the dead-letter topic, as the services do.
func withRetry(t *testing.T, next messaging.Handler, deadLetters messaging.Publisher) messaging.Handler {
	t.Helper()

	handler, err := retry.Handler(next, deadLetters, retry.Policy{
		MaxAttempts:    maxAttempts,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
		Multiplier:     2,
	})
	require.NoError(t, err)

	return handler
}

// recorder keeps the messages a consumer handled, in the order they arrived.
type recorder struct {
	mu       sync.Mutex
	messages []messaging.Message
}

// record reads a topic with a consumer group of its own until the test ends.
func record(t *testing.T, brokers []string, topic string) *recorder {
	t.Helper()

	r := &recorder{}
	startConsumer(t, brokers, newGroup(), topic, r.handle)

	return r
}

func (r *recorder) handle(_ context.Context, message messaging.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.messages = append(r.messages, message)

	return nil
}

func (r *recorder) received() []messaging.Message {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]messaging.Message(nil), r.messages...)
}

// receivedIDs returns the event ids of the messages, in the order they arrived.
func (r *recorder) receivedIDs() []string {
	messages := r.received()

	ids := make([]string, 0, len(messages))
	for _, message := range messages {
		ids = append(ids, message.Headers[events.HeaderEventID])
	}

	return ids
}

// storeEvent writes an event to the outbox of a service in a transaction of its own, which is
// committed or rolled back. It does not need the test, so the goroutines of a test can use it.
func storeEvent(ctx context.Context, pool *pgxpool.Pool, aggregateType string, envelope *events.Envelope, commit bool) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	// It does nothing after a commit
	defer func() { _ = tx.Rollback(ctx) }()

	if err := outbox.Add(ctx, tx, aggregateType, envelope); err != nil {
		return err
	}

	if !commit {
		return tx.Rollback(ctx)
	}

	return tx.Commit(ctx)
}

// addToOutbox stores an event in the outbox of a service, as a committed change of its state does.
func addToOutbox(t *testing.T, pool *pgxpool.Pool, aggregateType string, envelope *events.Envelope) {
	t.Helper()

	require.NoError(t, storeEvent(context.Background(), pool, aggregateType, envelope, true), "Failed to store event")
}

// newEvent creates a TransferRequested event of an aggregate, the start of a flow of its own.
func newEvent(t *testing.T, aggregateID string) *events.Envelope {
	t.Helper()

	envelope, err := events.New(
		events.Metadata{AggregateID: aggregateID, CorrelationID: "req-" + uuid.NewString(), SagaID: uuid.NewString()},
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

// toMessage returns the message the relay publishes for an event.
func toMessage(t *testing.T, topic string, envelope *events.Envelope) messaging.Message {
	t.Helper()

	value, err := json.Marshal(envelope)
	require.NoError(t, err)

	return messaging.Message{
		Topic: topic,
		Key:   envelope.AggregateID,
		Value: value,
		Headers: map[string]string{
			events.HeaderEventID:   envelope.EventID,
			events.HeaderEventType: envelope.Type,
		},
	}
}

// publishEvents sends the events straight to the topic, in order, as a relay would have.
func publishEvents(t *testing.T, publisher *kafka.Publisher, topic string, envelopes ...*events.Envelope) {
	t.Helper()

	messages := make([]messaging.Message, 0, len(envelopes))
	for _, envelope := range envelopes {
		messages = append(messages, toMessage(t, topic, envelope))
	}

	require.NoError(t, publisher.Publish(t.Context(), messages...), "Failed to publish")
}

// recordEffect is what a consumer does for an event: it changes its own state.
func recordEffect(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	_, err := tx.Exec(ctx, "INSERT INTO effects (event_id, aggregate_id) VALUES ($1, $2)",
		envelope.EventID, envelope.AggregateID)

	return err
}

// appliedEvents returns the events a consumer applied, in the order it applied them.
func appliedEvents(t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()

	rows, err := pool.Query(context.Background(), "SELECT event_id FROM effects ORDER BY sequence")
	require.NoError(t, err)

	applied, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)

	return applied
}

// countRows counts the rows of a table, optionally followed by a WHERE clause.
func countRows(t *testing.T, pool *pgxpool.Pool, from string) int {
	t.Helper()

	var n int
	require.NoError(t, pool.QueryRow(context.Background(), "SELECT count(*) FROM "+from).Scan(&n))

	return n
}

// eventIDs returns the ids of the events, in order.
func eventIDs(envelopes ...*events.Envelope) []string {
	ids := make([]string, 0, len(envelopes))
	for _, envelope := range envelopes {
		ids = append(ids, envelope.EventID)
	}

	return ids
}

// topicSize returns how many messages were ever published to a topic.
func topicSize(t *testing.T, brokers []string, topic string) int64 {
	t.Helper()

	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err, "Failed to create admin client")
	defer client.Close()

	offsets, err := kadm.NewClient(client).ListEndOffsets(t.Context(), topic)
	require.NoError(t, err)
	require.NoError(t, offsets.Error())

	var size int64

	offsets.Each(func(offset kadm.ListedOffset) { size += offset.Offset })

	return size
}
