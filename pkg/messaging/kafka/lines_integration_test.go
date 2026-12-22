package kafka_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/messaging/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// The publisher and the subscriber write one line each per message, that name the same record of the
// topic, the same event and the same trace.
//
//nolint:paralleltest // captures the default logger of the process and installs the propagator
func TestLines_OnePerMessageOnEachSide(t *testing.T) {
	brokers := requireKafka(t)

	previousLogger, previousPropagator := slog.Default(), otel.GetTextMapPropagator()
	t.Cleanup(func() {
		slog.SetDefault(previousLogger)
		otel.SetTextMapPropagator(previousPropagator)
	})

	var buffer bytes.Buffer
	slog.SetDefault(logger.New(&buffer, "test-service"))
	otel.SetTextMapPropagator(propagation.TraceContext{})

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"

	topic := newTopic(t, brokers, 1)
	message := messaging.Message{
		Topic: topic, Key: "transfer-1",
		Value: []byte(`{"event_id":"e-1","saga_id":"saga-1","correlation_id":"req-1","payload":{"amount":"MARKER"}}`),
		Headers: map[string]string{
			"event_id": "e-1", "event_type": "TransferRequested", "correlation_id": "req-1",
			"traceparent": "00-" + traceID + "-00f067aa0ba902b7-01",
		},
	}

	require.NoError(t, newPublisher(t, brokers).Publish(t.Context(), message, messaging.Message{Topic: topic, Value: []byte("MARKER")}))

	subscriber := newSubscriber(t, brokers, "group-"+topic, topic)
	received := consume(t, subscriber, 2)
	subscriber.Close()

	// What travels is what was given: the lines change nothing
	assert.Equal(t, message, received[0])
	assert.Nil(t, received[1].Headers)

	lines := map[string][]map[string]any{}

	for scanner := bufio.NewScanner(&buffer); scanner.Scan(); {
		var record map[string]any
		require.NoError(t, json.Unmarshal(scanner.Bytes(), &record))
		assert.NotContains(t, scanner.Text(), "MARKER")

		name, _ := record["msg"].(string)
		lines[name] = append(lines[name], record)
	}

	published, handled := lines["publish "+topic+" published"], lines["consume "+topic+" handled"]
	require.Len(t, published, 2)
	require.Len(t, handled, 2)

	for _, record := range []map[string]any{published[0], handled[0]} {
		assert.Equal(t, topic, record["messaging.topic"])
		assert.InDelta(t, 0, record["messaging.partition"], 0)
		assert.InDelta(t, 0, record["messaging.offset"], 0)
		assert.Equal(t, "e-1", record["event_id"])
		assert.Equal(t, "TransferRequested", record["event_type"])
		assert.Equal(t, "req-1", record["correlation_id"])
		assert.Equal(t, traceID, record["trace_id"])
		assert.Contains(t, record, "duration")
	}

	// The subscriber does not read the body: the inbox tells it the saga
	assert.Equal(t, "saga-1", published[0]["saga_id"])
	assert.Equal(t, "group-"+topic, handled[0]["messaging.consumer_group"])
	assert.NotContains(t, published[0], "messaging.consumer_group")
	assert.InDelta(t, 1, published[1]["messaging.offset"], 0)
}

// A batch the broker does not take has one line, however many messages it has.
//
//nolint:paralleltest // captures the default logger of the process
func TestLines_BatchThatIsNotPublished(t *testing.T) {
	message := func(id string) messaging.Message {
		return messaging.Message{
			Topic: "topic", Headers: map[string]string{"event_id": id, "event_type": "TransferRequested"},
			Value: []byte(`{"saga_id":"saga-` + id + `","correlation_id":"req-1"}`),
		}
	}

	timeout := func(ctx context.Context) (context.Context, context.CancelFunc) {
		return context.WithTimeout(ctx, 100*time.Millisecond)
	}
	shutdown := func(ctx context.Context) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(ctx)
		cancel()

		return ctx, cancel
	}

	tests := []struct {
		name      string
		context   func(context.Context) (context.Context, context.CancelFunc)
		batch     []messaging.Message
		wantLevel string
	}{
		{name: "one message", context: timeout, batch: []messaging.Message{message("e-1")}, wantLevel: "ERROR"},
		{name: "several messages", context: timeout, batch: []messaging.Message{message("e-1"), message("e-2"), message("e-3")}, wantLevel: "ERROR"},
		{name: "a shutdown", context: shutdown, batch: []messaging.Message{message("e-1"), message("e-2")}, wantLevel: "WARN"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buffer := captureLogs(t)

			publisher, err := kafka.NewPublisher(kafka.Cluster{Brokers: []string{"127.0.0.1:1"}})
			require.NoError(t, err)
			t.Cleanup(publisher.Close)

			ctx, cancel := tt.context(t.Context())
			defer cancel()

			var failed *messaging.PublishError
			require.ErrorAs(t, publisher.Publish(ctx, tt.batch...), &failed)
			assert.Len(t, failed.Failed, len(tt.batch), "The error still names every message")

			var record map[string]any
			require.NoError(t, json.Unmarshal(buffer.Bytes(), &record), "One line, got: %s", buffer.String())

			assert.Equal(t, tt.wantLevel, record["level"])
			assert.Equal(t, "publish topic failed", record["msg"])
			assert.Equal(t, "topic", record["messaging.topic"])
			assert.Equal(t, "failed", record["outcome"])
			assert.InDelta(t, len(tt.batch), record["failed_count"], 0)
			assert.InDelta(t, len(tt.batch), record["batch_size"], 0)
			assert.Equal(t, "e-1", record["event_id"], "The first one")
			assert.Equal(t, "saga-e-1", record["saga_id"])
			assert.NotContains(t, record, "messaging.offset")
			assert.NotEmpty(t, record["error.cause"])
		})
	}
}

// The messages of a batch the broker took keep a line each, next to the one of those it did not.
//
//nolint:paralleltest // captures the default logger of the process
func TestLines_BatchPublishedInPart(t *testing.T) {
	brokers := requireKafka(t)
	topic, missing := newTopic(t, brokers, 1), "missing-"+uuid.NewString()
	publisher := newPublisher(t, brokers)
	buffer := captureLogs(t)

	ctx, cancel := context.WithTimeout(t.Context(), consumeTimeout)
	defer cancel()

	require.Error(t, publisher.Publish(ctx,
		messaging.Message{Topic: topic, Value: []byte("1")}, messaging.Message{Topic: missing, Value: []byte("2")},
		messaging.Message{Topic: topic, Value: []byte("3")}, messaging.Message{Topic: missing, Value: []byte("4")},
	))

	assert.Equal(t, 2, strings.Count(buffer.String(), `"msg":"publish `+topic+` published"`))
	assert.Equal(t, 1, strings.Count(buffer.String(), `"msg":"publish `+missing+` failed"`))
	assert.Contains(t, buffer.String(), `"failed_count":2,"batch_size":4`)
}

// captureLogs replaces the default logger by one that writes to a buffer for the duration of the test.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	var buffer bytes.Buffer
	slog.SetDefault(logger.New(&buffer, "test-service"))

	return &buffer
}
