package kafka_test

import (
	"context"
	"testing"

	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/messaging/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// TestWatchDeadLetters reads the size of real dead-letter topics through the gauge.
//
//nolint:paralleltest // installs a meter provider, which the process shares
func TestWatchDeadLetters(t *testing.T) {
	brokers := requireKafka(t)

	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	failing, quiet := newTopic(t, brokers, 3), newTopic(t, brokers, 1)

	failingDLQ, quietDLQ := messaging.DeadLetterTopic(failing), messaging.DeadLetterTopic(quiet)
	require.NoError(t, kafka.EnsureTopics(t.Context(), kafka.Cluster{Brokers: brokers}, 3, failingDLQ, quietDLQ))
	waitForTopics(t, brokers, failingDLQ, quietDLQ)

	// Two messages of different keys, so they land on different partitions of the dead-letter topic
	publisher := newPublisher(t, brokers)
	publish(t, publisher, failingDLQ, "transfer-1", "poison")
	publish(t, publisher, failingDLQ, "transfer-2", "poison")

	stop, err := kafka.WatchDeadLetters(kafka.Cluster{Brokers: brokers}, failing, quiet)
	require.NoError(t, err)
	t.Cleanup(stop)

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))

	sizes := map[string]int64{}

	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "messaging.dlq.size" {
				continue
			}

			gauge, ok := m.Data.(metricdata.Gauge[int64])
			require.True(t, ok)

			for _, point := range gauge.DataPoints {
				topic, _ := point.Attributes.Value("topic")
				sizes[topic.AsString()] = point.Value
			}
		}
	}

	assert.Equal(t, map[string]int64{failingDLQ: 2, quietDLQ: 0}, sizes,
		"Each dead-letter topic is reported, empty ones as zero")
}

func TestWatchDeadLetters_NeedsBrokers(t *testing.T) {
	t.Parallel()

	_, err := kafka.WatchDeadLetters(kafka.Cluster{}, "wallet.transfer.events")

	require.ErrorIs(t, err, kafka.ErrNoBrokers)
}
