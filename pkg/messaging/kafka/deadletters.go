package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/telemetry"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// deadLetterReadTimeout bounds how long one reading of the dead-letter topics may take.
const deadLetterReadTimeout = 5 * time.Second

// WatchDeadLetters reports how many messages wait in the dead-letter topics of some topics, as
// the gauge messaging.dlq.size tagged with the dead-letter topic.
//
//   - The size is read from the broker each time the metrics are collected: the end offset minus
//     the start offset of every partition, so it is what the topic holds now, whoever wrote it.
//     Nothing consumes a dead-letter topic, so anything above zero is a message to look at.
//   - A reading that fails is logged and reports nothing, which an alert on missing data can catch.
//   - The gauge uses the meter provider telemetry.Setup installed, so it costs nothing when nothing
//     is exported.
//   - topics: the topics a service consumes. Their dead-letter topics are the ones watched.
//
// The returned function stops reporting and closes the connection to the brokers.
func WatchDeadLetters(cluster Cluster, topics ...string) (stop func(), err error) {
	if len(cluster.Brokers) == 0 {
		return nil, ErrNoBrokers
	}

	deadLetterTopics := make([]string, 0, len(topics))
	for _, topic := range topics {
		deadLetterTopics = append(deadLetterTopics, messaging.DeadLetterTopic(topic))
	}

	client, err := kgo.NewClient(cluster.connection()...)
	if err != nil {
		return nil, fmt.Errorf("failed to create the kafka client of the dead-letter gauge: %w", err)
	}

	admin := kadm.NewClient(client)
	meter := otel.Meter(telemetry.InstrumentationName)

	size, err := meter.Int64ObservableGauge("messaging.dlq.size",
		metric.WithDescription("Messages waiting in a dead-letter topic"),
		metric.WithUnit("{message}"))
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("failed to create the dead-letter gauge: %w", err)
	}

	registration, err := meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		sizes, err := deadLetterSizes(ctx, admin, deadLetterTopics)
		if err != nil {
			slog.WarnContext(ctx, "Dead-letter topics not measured", "error", err)
			return nil
		}

		for topic, messages := range sizes {
			observer.ObserveInt64(size, messages, metric.WithAttributes(attribute.String("topic", topic)))
		}

		return nil
	}, size)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("failed to register the dead-letter gauge: %w", err)
	}

	return func() {
		_ = registration.Unregister()
		client.Close()
	}, nil
}

// deadLetterSizes reads how many messages each topic holds.
func deadLetterSizes(ctx context.Context, admin *kadm.Client, topics []string) (map[string]int64, error) {
	ctx, cancel := context.WithTimeout(ctx, deadLetterReadTimeout)
	defer cancel()

	starts, err := admin.ListStartOffsets(ctx, topics...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the start offsets: %w", err)
	}

	ends, err := admin.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, fmt.Errorf("failed to read the end offsets: %w", err)
	}

	sizes := make(map[string]int64, len(topics))

	for _, topic := range topics {
		sizes[topic] = 0
	}

	var readErr error

	ends.Each(func(end kadm.ListedOffset) {
		if end.Err != nil {
			readErr = end.Err
			return
		}

		start, ok := starts.Lookup(end.Topic, end.Partition)
		if !ok || start.Err != nil {
			return
		}

		sizes[end.Topic] += end.Offset - start.Offset
	})

	if readErr != nil {
		return nil, fmt.Errorf("failed to read a partition: %w", readErr)
	}

	return sizes, nil
}
