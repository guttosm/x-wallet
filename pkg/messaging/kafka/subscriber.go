package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
	"go.opentelemetry.io/otel/trace"
)

const (
	// maxPartitionBytes bounds how much of each partition is fetched, and so processed before the
	// offsets are committed: a hundred events or so. The bound is per partition because a bound on
	// the records of a poll is spent on one partition before the next, and under a backlog the
	// partitions would be handled one after the other again.
	maxPartitionBytes = 128 << 10

	// maxParallelPartitions bounds how many partitions a consumer handles at the same time. Each
	// handler holds a database connection, and the busiest service has three consumers: together they
	// leave at least 4 of the 16 connections of its pool to its relay, its jobs and its requests.
	maxParallelPartitions = 4

	// commitTimeout is how long an offset commit may take, including the one made on shutdown.
	commitTimeout = 10 * time.Second
)

// Subscriber consumes messages from Kafka as a member of a consumer group.
type Subscriber struct {
	// The Kafka client used to fetch records and commit offsets.
	client *kgo.Client
	// The consumer group, kept for logging.
	group string
}

// The compiler checks that Subscriber satisfies the messaging contract.
var _ messaging.Subscriber = (*Subscriber)(nil)

// NewSubscriber creates a new instance of Subscriber.
//
//   - Offsets are never committed automatically. See Subscribe.
//   - A group that has no committed offset yet starts from the beginning of the topic, so nothing
//     published before its first run is skipped.
//   - group: the consumer group. Instances with the same group share the partitions.
func NewSubscriber(cluster Cluster, group string, topics ...string) (*Subscriber, error) {
	switch {
	case len(cluster.Brokers) == 0:
		return nil, ErrNoBrokers
	case group == "":
		return nil, ErrNoGroup
	case len(topics) == 0:
		return nil, ErrNoTopics
	}

	client, err := kgo.NewClient(append(cluster.connection(),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxPartitionBytes(maxPartitionBytes),
		// Keeps the partitions with this member while a batch is processed and committed
		kgo.BlockRebalanceOnPoll(),
	)...)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka subscriber: %w", err)
	}

	return &Subscriber{client: client, group: group}, nil
}

// Subscribe delivers the consumed messages to the handler, the partitions side by side.
//
//   - Messages of a partition are delivered in order, one at a time. The ones of different
//     partitions are delivered at the same time, so the handler must be safe for concurrent use.
//   - Each message has one log line, written when it ends. The handler finds its record with
//     messaging.DeliveryFrom.
//   - A message that is slow or being retried holds back its own partition. The others go on to the end
//     of what was fetched, and then wait for it.
//   - The offset of a message is committed only after the handler returned nil for it, which gives
//     at-least-once delivery: a message may be seen again, but is never lost.
//   - When the handler fails, its partition stops there and the others finish. What was processed is
//     committed and Subscribe returns the error. The failed message is delivered again to the next subscriber of the group. Retries and
//     dead-lettering wrap the handler, they do not live here.
//
// It returns nil when the context was cancelled, or what made the consumption stop.
func (s *Subscriber) Subscribe(ctx context.Context, handler messaging.Handler) error {
	for {
		fetches := s.client.PollFetches(ctx)

		if fetches.IsClientClosed() || ctx.Err() != nil {
			s.client.AllowRebalance()
			return nil
		}

		fetches.EachError(func(topic string, partition int32, err error) {
			slog.ErrorContext(ctx, "Kafka fetch failed", "group", s.group, "topic", topic, "partition", partition, "error", err)
		})

		err := s.process(ctx, fetches, handler)
		s.client.AllowRebalance()
		if err != nil {
			return err
		}
	}
}

// outcome is how the records of one partition ended.
type outcome struct {
	// The records the handler accepted.
	processed []*kgo.Record
	// The record that failed and the ones after it. Empty when none failed.
	unprocessed []*kgo.Record
	// Why the handler failed.
	err error
}

// process hands the fetched records to the handler, the partitions side by side, and commits the
// ones it accepted.
func (s *Subscriber) process(ctx context.Context, fetches kgo.Fetches, handler messaging.Handler) error {
	var partitions [][]*kgo.Record

	fetches.EachPartition(func(partition kgo.FetchTopicPartition) {
		if len(partition.Records) > 0 {
			partitions = append(partitions, partition.Records)
		}
	})

	outcomes := make([]outcome, len(partitions))
	slots := make(chan struct{}, maxParallelPartitions)

	var wg sync.WaitGroup

	for i, records := range partitions {
		slots <- struct{}{}

		wg.Go(func() {
			defer func() { <-slots }()

			outcomes[i] = s.processPartition(ctx, records, handler)
		})
	}

	wg.Wait()

	var (
		processed, unprocessed []*kgo.Record
		handlerErr             error
	)

	for _, partition := range outcomes {
		processed = append(processed, partition.processed...)
		unprocessed = append(unprocessed, partition.unprocessed...)
		handlerErr = errors.Join(handlerErr, partition.err)
	}

	if len(unprocessed) > 0 {
		// The client already fetched past this batch. Without a rewind the next Subscribe would
		// go on after it, and the first message it commits would skip the failed one for good
		s.rewind(unprocessed)
	}

	if err := s.commit(ctx, processed); err != nil {
		// The handler error is the cause worth reporting when both happen
		if handlerErr != nil {
			slog.ErrorContext(ctx, "Kafka offset commit failed", "group", s.group, "error", err)
			return handlerErr
		}
		return err
	}

	return handlerErr
}

// processPartition hands the records of one partition to the handler, in order, and stops at the
// first that fails.
func (s *Subscriber) processPartition(ctx context.Context, records []*kgo.Record, handler messaging.Handler) outcome {
	for i, record := range records {
		// A shutdown leaves the rest of the batch uncommitted, for the next subscriber
		if ctx.Err() != nil {
			return outcome{processed: records[:i]}
		}

		if err := s.handle(ctx, record, handler); err != nil {
			return outcome{
				processed:   records[:i],
				unprocessed: records[i:],
				err: fmt.Errorf("failed to handle message (topic %s, partition %d, offset %d): %w",
					record.Topic, record.Partition, record.Offset, err),
			}
		}
	}

	return outcome{processed: records}
}

// handle gives one record to the handler inside a consumer span that continues the trace of the
// message, with its correlation_id in the context for the logs, and writes the line of the message.
func (s *Subscriber) handle(ctx context.Context, record *kgo.Record, handler messaging.Handler) error {
	start := time.Now()
	message := toMessage(record)
	eventID, eventType := message.Headers[events.HeaderEventID], message.Headers[events.HeaderEventType]

	ctx, span := otel.Tracer(telemetry.InstrumentationName).Start(
		telemetry.Extract(ctx, message.Headers), "process "+record.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingOperationTypeProcess,
			semconv.MessagingDestinationName(record.Topic),
			semconv.MessagingDestinationPartitionID(strconv.Itoa(int(record.Partition))),
			semconv.MessagingKafkaOffset(int(record.Offset)),
			semconv.MessagingConsumerGroupName(s.group),
			semconv.MessagingMessageID(eventID),
			attribute.String("messaging.event_type", eventType),
		),
	)
	defer span.End()

	delivery := messaging.NewDelivery(record.Topic, record.Partition, record.Offset, s.group, eventID, eventType)

	err := handler(messaging.WithDelivery(ctx, delivery), message)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "message not handled")
	}

	delivery.Log(ctx, time.Since(start), err)

	return err
}

// rewind moves the fetch position of each partition back to the first of the records that were
// fetched and not processed, so the next poll delivers them again, in order.
func (s *Subscriber) rewind(unprocessed []*kgo.Record) {
	offsets := map[string]map[int32]kgo.EpochOffset{}

	for _, record := range unprocessed {
		partitions, ok := offsets[record.Topic]
		if !ok {
			partitions = map[int32]kgo.EpochOffset{}
			offsets[record.Topic] = partitions
		}

		if first, seen := partitions[record.Partition]; !seen || record.Offset < first.Offset {
			partitions[record.Partition] = kgo.EpochOffset{Epoch: record.LeaderEpoch, Offset: record.Offset}
		}
	}

	s.client.SetOffsets(offsets)
}

// commit confirms the processed records to Kafka.
func (s *Subscriber) commit(ctx context.Context, records []*kgo.Record) error {
	if len(records) == 0 {
		return nil
	}

	// What was processed must be committed even when the subscriber is shutting down
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()

	if err := s.client.CommitRecords(ctx, records...); err != nil {
		return fmt.Errorf("failed to commit kafka offsets: %w", err)
	}

	return nil
}

// Close leaves the consumer group and releases the connections to Kafka.
func (s *Subscriber) Close() {
	s.client.CloseAllowingRebalance()
}
