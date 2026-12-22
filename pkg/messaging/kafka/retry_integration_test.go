package kafka_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/messaging/kafka"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetryHandler_PoisonMessageGoesToTheDeadLetterTopicAndTheConsumerMovesOn(t *testing.T) {
	t.Parallel()

	brokers := requireKafka(t)
	topic := newTopic(t, brokers, 1)
	deadLetterTopic := messaging.DeadLetterTopic(topic)
	require.NoError(t, kafka.EnsureTopics(t.Context(), kafka.Cluster{Brokers: brokers}, 1, deadLetterTopic))
	waitForTopics(t, brokers, deadLetterTopic)

	publisher := newPublisher(t, brokers)
	publish(t, publisher, topic, "transfer-1", "ok-1", "poison", "flaky", "ok-2")

	var (
		handled       []string
		flakyFailures int
	)

	next := func(_ context.Context, message messaging.Message) error {
		switch value := string(message.Value); value {
		case "poison":
			return retry.Permanent(errors.New("unknown account"))
		case "flaky":
			// Fails twice, like a database that is briefly unavailable
			if flakyFailures < 2 {
				flakyFailures++
				return errors.New("database unavailable")
			}

			fallthrough
		default:
			handled = append(handled, value)
			return nil
		}
	}

	handler, err := retry.Handler(next, publisher, retry.Policy{
		MaxAttempts:    4,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
		Multiplier:     2,
	})
	require.NoError(t, err)

	group := "group-" + uuid.NewString()
	subscriber := newSubscriber(t, brokers, group, topic)

	ctx, cancel := context.WithTimeout(t.Context(), consumeTimeout)
	defer cancel()

	// The poison message does not stop the consumer: the messages after it are handled
	err = subscriber.Subscribe(ctx, func(ctx context.Context, message messaging.Message) error {
		defer func() {
			if len(handled) == 3 {
				cancel()
			}
		}()

		return handler(ctx, message)
	})
	subscriber.Close()

	require.NoError(t, err)

	assert.Equal(t, []string{"ok-1", "flaky", "ok-2"}, handled)
	assert.Equal(t, 2, flakyFailures)

	// The poison message is in the dead-letter topic, with why it is there
	deadLetters := consume(t, newSubscriber(t, brokers, "dlq-"+uuid.NewString(), deadLetterTopic), 1)

	require.Len(t, deadLetters, 1)
	assert.Equal(t, "transfer-1", deadLetters[0].Key)
	assert.Equal(t, "poison", string(deadLetters[0].Value))
	assert.Equal(t, topic, deadLetters[0].Headers[messaging.HeaderDeadLetterTopic])
	assert.Equal(t, "unknown account", deadLetters[0].Headers[messaging.HeaderDeadLetterError])
	assert.Equal(t, messaging.DeadLetterReasonPermanent, deadLetters[0].Headers[messaging.HeaderDeadLetterReason])
	assert.Equal(t, "1", deadLetters[0].Headers[messaging.HeaderDeadLetterAttempts])
	assert.NotEmpty(t, deadLetters[0].Headers[messaging.HeaderDeadLetterFailedAt])

	// Its offset was committed, so it is not delivered to the group again: a new member, now
	// alone in the group, only receives what is published after it
	publish(t, publisher, topic, "transfer-1", "ok-3")

	again := newSubscriber(t, brokers, group, topic)
	defer again.Close()

	assert.Equal(t, []string{"ok-3"}, values(consume(t, again, 1)))
}
