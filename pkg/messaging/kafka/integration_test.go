package kafka_test

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/messaging/kafka"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
)

// How long a test waits for messages before giving up
const consumeTimeout = 60 * time.Second

// testBrokers are the brokers of the Kafka container shared by the tests of this package.
// It is empty in short mode, when no container is started.
var testBrokers []string

func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}

	ctx := context.Background()

	// The broker is started by the helper the other packages use, and terminated here
	kafkaC, brokers, err := testutil.StartKafka(ctx)
	if err != nil {
		_ = testcontainers.TerminateContainer(kafkaC)
		log.Fatalf("Failed to start Kafka container: %v", err)
	}
	testBrokers = brokers

	code := m.Run()

	if err := testcontainers.TerminateContainer(kafkaC); err != nil {
		log.Printf("Failed to terminate Kafka container: %v", err)
	}
	os.Exit(code)
}

// requireKafka skips the test in short mode and returns the brokers of the shared container.
func requireKafka(t *testing.T) []string {
	t.Helper()

	if testing.Short() {
		t.Skip("Skipping test that needs Docker in short mode")
	}

	return testBrokers
}

// newTopic creates a topic with a unique name, so tests do not see each other's messages.
func newTopic(t *testing.T, brokers []string, partitions int32) string {
	t.Helper()

	topic := "test-" + uuid.NewString()
	require.NoError(t, kafka.EnsureTopics(t.Context(), kafka.Cluster{Brokers: brokers}, partitions, topic), "Failed to create topic")
	waitForTopics(t, brokers, topic)

	return topic
}

// waitForTopics waits until the brokers serve every partition of the topics. A publish that
// comes before it fails, as if the topic did not exist.
func waitForTopics(t *testing.T, brokers []string, topics ...string) {
	t.Helper()

	testutil.WaitForKafkaTopics(t, brokers, topics...)
}

func newPublisher(t *testing.T, brokers []string) *kafka.Publisher {
	t.Helper()

	publisher, err := kafka.NewPublisher(kafka.Cluster{Brokers: brokers})
	require.NoError(t, err, "Failed to create publisher")
	t.Cleanup(publisher.Close)

	return publisher
}

func newSubscriber(t *testing.T, brokers []string, group, topic string) *kafka.Subscriber {
	t.Helper()

	subscriber, err := kafka.NewSubscriber(kafka.Cluster{Brokers: brokers}, group, topic)
	require.NoError(t, err, "Failed to create subscriber")

	return subscriber
}

// publish sends one message per value, in order, all with the same key.
func publish(t *testing.T, publisher *kafka.Publisher, topic, key string, values ...string) {
	t.Helper()

	messages := make([]messaging.Message, 0, len(values))
	for _, value := range values {
		messages = append(messages, messaging.Message{Topic: topic, Key: key, Value: []byte(value)})
	}

	require.NoError(t, publisher.Publish(t.Context(), messages...), "Failed to publish")
}

// consume runs the subscriber until it has handled n messages, then stops it and returns them.
func consume(t *testing.T, subscriber *kafka.Subscriber, n int) []messaging.Message {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), consumeTimeout)
	defer cancel()

	var (
		mu       sync.Mutex
		received []messaging.Message
	)

	err := subscriber.Subscribe(ctx, func(_ context.Context, message messaging.Message) error {
		mu.Lock()
		defer mu.Unlock()

		received = append(received, message)
		if len(received) == n {
			cancel()
		}
		return nil
	})

	require.NoError(t, err)
	require.Len(t, received, n, "Timed out waiting for messages")

	return received
}

// values returns the bodies of the messages, in the order they were consumed.
func values(messages []messaging.Message) []string {
	result := make([]string, 0, len(messages))
	for _, message := range messages {
		result = append(result, string(message.Value))
	}
	return result
}

func TestPublishSubscribe_RoundTrip(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := newTopic(t, brokers, 3)
	publisher := newPublisher(t, brokers)

	const keys, perKey = 4, 5

	var messages []messaging.Message
	for sequence := range perKey {
		for key := range keys {
			messages = append(messages, messaging.Message{
				Topic:   topic,
				Key:     fmt.Sprintf("account-%d", key),
				Value:   fmt.Appendf(nil, "%d", sequence),
				Headers: map[string]string{"event_type": "TransferRequested", "sequence": fmt.Sprint(sequence)},
			})
		}
	}
	require.NoError(t, publisher.Publish(t.Context(), messages...))

	subscriber := newSubscriber(t, brokers, "group-"+uuid.NewString(), topic)
	defer subscriber.Close()

	received := consume(t, subscriber, keys*perKey)

	byKey := map[string][]string{}
	for _, message := range received {
		assert.Equal(t, topic, message.Topic)
		assert.Equal(t, "TransferRequested", message.Headers["event_type"])
		assert.Equal(t, string(message.Value), message.Headers["sequence"])
		byKey[message.Key] = append(byKey[message.Key], string(message.Value))
	}

	// Messages of the same key share a partition, so they arrive in the order they were published
	require.Len(t, byKey, keys)
	for key, sequence := range byKey {
		assert.Equal(t, []string{"0", "1", "2", "3", "4"}, sequence, "Messages of %s out of order", key)
	}
}

func TestSubscriber_CommittedMessagesAreNotRedelivered(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := newTopic(t, brokers, 1)
	publisher := newPublisher(t, brokers)
	group := "group-" + uuid.NewString()

	publish(t, publisher, topic, "account-1", "1", "2", "3")

	first := newSubscriber(t, brokers, group, topic)
	assert.Equal(t, []string{"1", "2", "3"}, values(consume(t, first, 3)))
	first.Close()

	publish(t, publisher, topic, "account-1", "4", "5")

	// The group resumes after the last committed offset, even with a new member
	second := newSubscriber(t, brokers, group, topic)
	defer second.Close()
	assert.Equal(t, []string{"4", "5"}, values(consume(t, second, 2)))
}

func TestSubscriber_FailedMessageIsNotCommitted(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := newTopic(t, brokers, 1)
	publisher := newPublisher(t, brokers)
	group := "group-" + uuid.NewString()

	publish(t, publisher, topic, "account-1", "1", "2", "3")

	errHandler := errors.New("ledger unavailable")

	ctx, cancel := context.WithTimeout(t.Context(), consumeTimeout)
	defer cancel()

	var handled []string
	first := newSubscriber(t, brokers, group, topic)
	err := first.Subscribe(ctx, func(_ context.Context, message messaging.Message) error {
		handled = append(handled, string(message.Value))
		if string(message.Value) == "2" {
			return errHandler
		}
		return nil
	})
	first.Close()

	// The subscriber stops at the message it could not process
	require.ErrorIs(t, err, errHandler)
	assert.Contains(t, err.Error(), topic)
	assert.Equal(t, []string{"1", "2"}, handled)

	// Only the message before the failure was committed, so the failed one comes back
	second := newSubscriber(t, brokers, group, topic)
	defer second.Close()
	assert.Equal(t, []string{"2", "3"}, values(consume(t, second, 2)))
}

func TestSubscriber_PartitionsAreHandledSideBySide(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := newTopic(t, brokers, 2)
	publisher := newPublisher(t, brokers)
	group := "group-" + uuid.NewString()

	// Enough keys for both partitions to have messages
	for i := range 20 {
		publish(t, publisher, topic, fmt.Sprintf("account-%d", i), fmt.Sprintf("message-%d", i))
	}

	ctx, cancel := context.WithTimeout(t.Context(), consumeTimeout)
	defer cancel()

	// Each handler waits for another one to be running, which never happens one after the other
	var (
		mu      sync.Mutex
		running int
		met     = make(chan struct{})
	)

	subscriber := newSubscriber(t, brokers, group, topic)
	defer subscriber.Close()

	err := subscriber.Subscribe(ctx, func(ctx context.Context, _ messaging.Message) error {
		mu.Lock()
		running++
		if running == 2 {
			close(met)
			cancel()
		}
		mu.Unlock()

		// The wait is bounded because a poll may bring one partition only. The next one brings both
		select {
		case <-met:
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
			mu.Lock()
			running--
			mu.Unlock()
		}

		return nil
	})

	require.NoError(t, err)

	select {
	case <-met:
	default:
		t.Fatal("The partitions were handled one after the other")
	}
}

func TestSubscriber_AFailureLeavesTheOtherPartitionsAlone(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := newTopic(t, brokers, 2)
	publisher := newPublisher(t, brokers)
	group := "group-" + uuid.NewString()

	const total = 20

	want := make([]string, 0, total)
	for i := range total {
		want = append(want, fmt.Sprintf("message-%d", i))
		publish(t, publisher, topic, fmt.Sprintf("account-%d", i), want[i])
	}

	ctx, cancel := context.WithTimeout(t.Context(), consumeTimeout)
	defer cancel()

	errHandler := errors.New("ledger unavailable")

	var (
		mu       sync.Mutex
		accepted []string
	)

	first := newSubscriber(t, brokers, group, topic)
	err := first.Subscribe(ctx, func(_ context.Context, message messaging.Message) error {
		if string(message.Value) == want[0] {
			return errHandler
		}

		mu.Lock()
		defer mu.Unlock()

		accepted = append(accepted, string(message.Value))

		return nil
	})
	first.Close()

	require.ErrorIs(t, err, errHandler)

	// What was accepted is not delivered again; the failed message and the ones behind it are
	second := newSubscriber(t, brokers, group, topic)
	defer second.Close()

	redelivered := values(consume(t, second, total-len(accepted)))

	assert.Contains(t, redelivered, want[0])
	assert.ElementsMatch(t, want, append(accepted, redelivered...), "Every message is accepted exactly once")
}

func TestSubscriber_GroupsReceiveTheSameMessages(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := newTopic(t, brokers, 1)
	publisher := newPublisher(t, brokers)

	publish(t, publisher, topic, "account-1", "1", "2", "3")

	// The groups read the topic at the same time, each from its own offset
	tests := []struct {
		name  string
		group string
	}{
		{name: "fraud group", group: "fraud-" + uuid.NewString()},
		{name: "ledger group", group: "ledger-" + uuid.NewString()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			subscriber := newSubscriber(t, brokers, tt.group, topic)
			defer subscriber.Close()

			assert.Equal(t, []string{"1", "2", "3"}, values(consume(t, subscriber, 3)), "Group %s", tt.group)
		})
	}
}

func TestSubscriber_GroupMembersShareTheMessages(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := newTopic(t, brokers, 4)
	publisher := newPublisher(t, brokers)
	group := "group-" + uuid.NewString()

	const total = 40

	ctx, cancel := context.WithTimeout(t.Context(), consumeTimeout)
	defer cancel()

	var (
		mu       sync.Mutex
		received = map[string]int{}
		wg       sync.WaitGroup
	)

	for range 2 {
		subscriber := newSubscriber(t, brokers, group, topic)
		defer subscriber.Close()

		wg.Go(func() {
			err := subscriber.Subscribe(ctx, func(_ context.Context, message messaging.Message) error {
				mu.Lock()
				defer mu.Unlock()

				received[string(message.Value)]++
				if len(received) == total {
					cancel()
				}
				return nil
			})
			assert.NoError(t, err)
		})
	}

	for i := range total {
		publish(t, publisher, topic, fmt.Sprintf("account-%d", i), fmt.Sprintf("message-%d", i))
	}

	wg.Wait()

	// Offsets are committed before a rebalance is allowed, so no member repeats the work of another
	require.Len(t, received, total, "Timed out waiting for messages")
	for value, count := range received {
		assert.Equal(t, 1, count, "%s was delivered %d times", value, count)
	}
}

func TestSubscriber_StopsWhenTheContextIsCancelled(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := newTopic(t, brokers, 1)

	subscriber := newSubscriber(t, brokers, "group-"+uuid.NewString(), topic)
	defer subscriber.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	err := subscriber.Subscribe(ctx, func(_ context.Context, _ messaging.Message) error {
		return errors.New("no message was published")
	})

	assert.NoError(t, err)
}

func TestPublisher_UnknownTopic(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	publisher := newPublisher(t, brokers)

	ctx, cancel := context.WithTimeout(t.Context(), consumeTimeout)
	defer cancel()

	// Topics are not created on demand, so a typo in a topic name fails loudly
	err := publisher.Publish(ctx, messaging.Message{Topic: "missing-" + uuid.NewString(), Value: []byte("body")})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to publish to kafka")

	var publishErr *messaging.PublishError
	require.ErrorAs(t, err, &publishErr)
	assert.Contains(t, publishErr.Failed, 0)
}

func TestPublisher_FailedMessageDoesNotStopTheOthers(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := newTopic(t, brokers, 1)
	publisher := newPublisher(t, brokers)

	ctx, cancel := context.WithTimeout(t.Context(), consumeTimeout)
	defer cancel()

	err := publisher.Publish(ctx,
		messaging.Message{Topic: topic, Key: "account-1", Value: []byte("first")},
		messaging.Message{Topic: "missing-" + uuid.NewString(), Key: "account-1", Value: []byte("lost")},
		messaging.Message{Topic: topic, Key: "account-1", Value: []byte("second")},
	)

	// The error names the message that failed, by its position in the batch
	var publishErr *messaging.PublishError
	require.ErrorAs(t, err, &publishErr)
	require.Len(t, publishErr.Failed, 1)
	assert.Contains(t, publishErr.Failed, 1)

	subscriber := newSubscriber(t, brokers, "group-"+uuid.NewString(), topic)
	defer subscriber.Close()

	assert.Equal(t, []string{"first", "second"}, values(consume(t, subscriber, 2)))
}

func TestPublisher_Ping(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)

	tests := []struct {
		name      string
		brokers   []string
		timeout   time.Duration
		expectErr bool
	}{
		{name: "reachable cluster", brokers: brokers, timeout: consumeTimeout},
		{name: "unreachable cluster", brokers: []string{"127.0.0.1:1"}, timeout: 2 * time.Second, expectErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			publisher := newPublisher(t, tt.brokers)

			ctx, cancel := context.WithTimeout(t.Context(), tt.timeout)
			defer cancel()

			err := publisher.Ping(ctx)

			if tt.expectErr {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
		})
	}
}

func TestEnsureTopics_IsIdempotent(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := "test-" + uuid.NewString()

	require.NoError(t, kafka.EnsureTopics(t.Context(), kafka.Cluster{Brokers: brokers}, 2, topic))
	require.NoError(t, kafka.EnsureTopics(t.Context(), kafka.Cluster{Brokers: brokers}, 2, topic))
	waitForTopics(t, brokers, topic)

	publisher := newPublisher(t, brokers)
	publish(t, publisher, topic, "account-1", "1")
}

func TestEnsureTopicsWithin_CreatesTheTopics(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := "test-" + uuid.NewString()

	require.NoError(t, kafka.EnsureTopicsWithin(t.Context(), kafka.Cluster{Brokers: brokers}, 2, 30*time.Second, topic))
	waitForTopics(t, brokers, topic)

	publisher := newPublisher(t, brokers)
	publish(t, publisher, topic, "account-1", "1")
}
