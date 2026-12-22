package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"
)

// deliveryTimeout is how long a message may wait for the broker before the publish fails.
const deliveryTimeout = 30 * time.Second

// Publisher sends messages to Kafka.
type Publisher struct {
	// The Kafka client used to produce records.
	client *kgo.Client
}

// The compiler checks that Publisher satisfies the messaging contract.
var _ messaging.Publisher = (*Publisher)(nil)

// NewPublisher creates a new instance of Publisher.
//
//   - Does not connect right away, so a service can start while Kafka is still down.
//   - Produces with acks from all in-sync replicas and idempotence, so a retry inside the client
//     never duplicates or reorders records.
//
// It fails if no broker was given or the client could not be created.
func NewPublisher(cluster Cluster) (*Publisher, error) {
	if len(cluster.Brokers) == 0 {
		return nil, ErrNoBrokers
	}

	client, err := kgo.NewClient(append(cluster.connection(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(deliveryTimeout),
	)...)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka publisher: %w", err)
	}

	return &Publisher{client: client}, nil
}

// Publish sends the messages to Kafka and waits for the brokers to confirm them.
//
//   - Messages with the same key go to the same partition, in the order they were given.
//   - A message that fails does not stop the others. The error names the ones that failed, so the
//     caller can publish only those again.
//   - A message reported as failed may still have been written, if its confirmation was lost.
//     Publishing it again is safe as long as consumers are idempotent.
//   - Each message the broker wrote has one log line, with where it is. The ones that failed share
//     one: when the broker is down, the whole batch fails for the same reason, again and again.
//
// The error is a *messaging.PublishError with the messages Kafka did not confirm, if any.
func (p *Publisher) Publish(ctx context.Context, messages ...messaging.Message) error {
	if len(messages) == 0 {
		return nil
	}

	// Results come back in the order the brokers answer, not in the order of the batch
	records := make([]*kgo.Record, 0, len(messages))
	positions := make(map[*kgo.Record]int, len(messages))

	for position, message := range messages {
		record := toRecord(message)
		records = append(records, record)
		positions[record] = position
	}

	start := time.Now()
	results := p.client.ProduceSync(ctx, records...)
	duration := time.Since(start)

	failed := make(map[int]error)
	for _, result := range results {
		position := positions[result.Record]
		if result.Err != nil {
			failed[position] = result.Err
			continue
		}

		logPublished(ctx, messages[position], result.Record, duration)
	}

	if len(failed) > 0 {
		logFailed(ctx, messages, failed, duration)

		return fmt.Errorf("failed to publish to kafka: %w", &messaging.PublishError{Failed: failed})
	}

	return nil
}

// The fields of the line of the messages that failed: how many they are, and out of how many.
const (
	failedCountKey = "failed_count"
	batchSizeKey   = "batch_size"
)

// logPublished writes the line of one message, as "publish wallet.fraud.events published".
//
//   - duration: how long the brokers took to answer for the batch of the message.
func logPublished(ctx context.Context, message messaging.Message, record *kgo.Record, duration time.Duration) {
	if !slog.Default().Enabled(ctx, slog.LevelInfo) {
		return
	}

	attrs := append(messageAttrs(message),
		slog.Int(logger.MessagingPartitionKey, int(record.Partition)),
		slog.Int64(logger.MessagingOffsetKey, record.Offset),
		slog.String(logger.OutcomeKey, messaging.OutcomePublished),
		slog.Duration(logger.DurationKey, duration),
	)

	slog.LogAttrs(messageContext(ctx, message), slog.LevelInfo,
		"publish "+message.Topic+" "+messaging.OutcomePublished, attrs...)
}

// logFailed writes the only line of the messages of a batch that failed, as "publish
// wallet.fraud.events failed". It names the first of them, and why that one failed.
//
//   - failed: why each message failed, by its position in the batch. Not empty.
//   - Uses the error level, or warn when ctx was cancelled: a shutdown is not a failure of the broker.
func logFailed(ctx context.Context, messages []messaging.Message, failed map[int]error, duration time.Duration) {
	level := slog.LevelError
	if errors.Is(ctx.Err(), context.Canceled) {
		level = slog.LevelWarn
	}

	first := slices.Min(slices.Collect(maps.Keys(failed)))
	message := messages[first]

	attrs := append(messageAttrs(message),
		slog.String(logger.OutcomeKey, messaging.OutcomeFailed),
		slog.Int(failedCountKey, len(failed)),
		slog.Int(batchSizeKey, len(messages)),
		slog.Duration(logger.DurationKey, duration),
		slog.String(logger.ErrorCauseKey, logger.Cause(failed[first])),
	)

	slog.LogAttrs(messageContext(ctx, message), level,
		"publish "+message.Topic+" "+messaging.OutcomeFailed, attrs...)
}

// messageAttrs returns the fields that name a message: its topic, and the event it carries.
func messageAttrs(message messaging.Message) []slog.Attr {
	attrs := make([]slog.Attr, 0, 8)
	attrs = append(attrs, slog.String(logger.MessagingTopicKey, message.Topic))

	if id := message.Headers[events.HeaderEventID]; id != "" {
		attrs = append(attrs, slog.String(logger.EventIDKey, id))
	}

	if name := message.Headers[events.HeaderEventType]; name != "" {
		attrs = append(attrs, slog.String(logger.EventTypeKey, name))
	}

	return attrs
}

// messageContext returns the context of the line of a message. A batch holds the events of several
// sagas, so the ids come from each message: the trace from its headers, and the others from its
// envelope.
func messageContext(ctx context.Context, message messaging.Message) context.Context {
	ctx = telemetry.Extract(ctx, message.Headers)

	var envelope struct {
		SagaID        string `json:"saga_id"`
		CorrelationID string `json:"correlation_id"`
	}

	// A body that is not an envelope is published as it is, and its line has no ids
	if json.Unmarshal(message.Value, &envelope) != nil {
		return ctx
	}

	if envelope.CorrelationID != "" {
		ctx = logger.WithCorrelationID(ctx, envelope.CorrelationID)
	}

	if envelope.SagaID != "" {
		ctx = logger.WithSagaID(ctx, envelope.SagaID)
	}

	return ctx
}

// Ping reports whether the Kafka cluster is reachable. It is used by the readiness probe.
func (p *Publisher) Ping(ctx context.Context) error {
	return p.client.Ping(ctx)
}

// Close waits for buffered records and releases the connections to Kafka.
func (p *Publisher) Close() {
	p.client.Close()
}
