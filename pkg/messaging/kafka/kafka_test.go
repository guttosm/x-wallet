package kafka_test

import (
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/messaging/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestToRecord(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		message  messaging.Message
		expected *kgo.Record
	}{
		{
			name: "with key and headers",
			message: messaging.Message{
				Topic:   "transfers",
				Key:     "transfer-001",
				Value:   []byte(`{"amount":"1500"}`),
				Headers: map[string]string{"event_type": "TransferRequested"},
			},
			expected: &kgo.Record{
				Topic:   "transfers",
				Key:     []byte("transfer-001"),
				Value:   []byte(`{"amount":"1500"}`),
				Headers: []kgo.RecordHeader{{Key: "event_type", Value: []byte("TransferRequested")}},
			},
		},
		{
			name:     "without key and headers",
			message:  messaging.Message{Topic: "transfers", Value: []byte("body")},
			expected: &kgo.Record{Topic: "transfers", Value: []byte("body")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The whole record is compared, so a key that must be nil cannot be an empty one
			assert.Equal(t, tt.expected, kafka.ToRecord(tt.message))
		})
	}
}

func TestToMessage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		record   *kgo.Record
		expected messaging.Message
	}{
		{
			name: "with key and headers",
			record: &kgo.Record{
				Topic: "transfers",
				Key:   []byte("transfer-001"),
				Value: []byte("body"),
				Headers: []kgo.RecordHeader{
					{Key: "event_type", Value: []byte("TransferRequested")},
					{Key: "correlation_id", Value: []byte("req-123")},
				},
			},
			expected: messaging.Message{
				Topic:   "transfers",
				Key:     "transfer-001",
				Value:   []byte("body"),
				Headers: map[string]string{"event_type": "TransferRequested", "correlation_id": "req-123"},
			},
		},
		{
			name:     "without key and headers",
			record:   &kgo.Record{Topic: "transfers", Value: []byte("body")},
			expected: messaging.Message{Topic: "transfers", Value: []byte("body")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The whole message is compared, so headers that must be nil cannot be an empty map
			assert.Equal(t, tt.expected, kafka.ToMessage(tt.record))
		})
	}
}

func TestNewPublisher_RequiresBrokers(t *testing.T) {
	t.Parallel()

	publisher, err := kafka.NewPublisher(kafka.Cluster{})

	require.ErrorIs(t, err, kafka.ErrNoBrokers)
	assert.Nil(t, publisher)
}

func TestNewSubscriber_RequiresSettings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		brokers     []string
		group       string
		topics      []string
		expectedErr error
	}{
		{name: "missing brokers", group: "ledger-service", topics: []string{"transfers"}, expectedErr: kafka.ErrNoBrokers},
		{name: "missing group", brokers: []string{"localhost:9094"}, topics: []string{"transfers"}, expectedErr: kafka.ErrNoGroup},
		{name: "missing topics", brokers: []string{"localhost:9094"}, group: "ledger-service", expectedErr: kafka.ErrNoTopics},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			subscriber, err := kafka.NewSubscriber(kafka.Cluster{Brokers: tt.brokers}, tt.group, tt.topics...)

			require.ErrorIs(t, err, tt.expectedErr)
			assert.Nil(t, subscriber)
		})
	}
}

func TestNewPublisher_DoesNotNeedKafkaToStart(t *testing.T) {
	t.Parallel()

	publisher, err := kafka.NewPublisher(kafka.Cluster{Brokers: []string{"127.0.0.1:1"}})

	require.NoError(t, err)
	publisher.Close()
}

func TestEnsureTopics_RequiresBrokers(t *testing.T) {
	t.Parallel()

	err := kafka.EnsureTopics(t.Context(), kafka.Cluster{}, 1, "transfers")

	require.ErrorIs(t, err, kafka.ErrNoBrokers)
}

func TestEnsureTopicsWithin_RequiresBrokers(t *testing.T) {
	t.Parallel()

	err := kafka.EnsureTopicsWithin(t.Context(), kafka.Cluster{}, 1, time.Minute, "topic")

	assert.ErrorIs(t, err, kafka.ErrNoBrokers)
}

func TestEnsureTopicsWithin_GivesUpWhenTheBrokersStayUnreachable(t *testing.T) {
	t.Parallel()

	start := time.Now()

	err := kafka.EnsureTopicsWithin(t.Context(), kafka.Cluster{Brokers: []string{"127.0.0.1:1"}}, 1, 2*time.Second, "topic")

	require.Error(t, err)
	assert.Less(t, time.Since(start), 15*time.Second)
}
