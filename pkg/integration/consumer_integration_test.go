package integration_test

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/messaging/kafka"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// consumerName is the name the consumer under test records the events it handled with.
const consumerName = "it-consumer"

var (
	errDatabaseUnavailable = errors.New("database unavailable")
	errUnknownAccount      = errors.New("unknown account")
)

// TestConsumer_FailingMessageIsRetriedOrDeadLettered runs the pipeline of a service consumer
// against real Kafka and PostgreSQL: a message read from the topic goes through the retry policy
// and the inbox to a handler that writes to the database. The message under test sits between
// two that succeed, so the cases also show that the consumer moves on.
func TestConsumer_FailingMessageIsRetriedOrDeadLettered(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string

		// body replaces the event of the message under test, when it is not empty
		body string

		// fail is what the handler returns for the message under test, given how many times it ran
		fail func(run int) error

		// What is expected of the message under test
		applied      bool
		runs         int
		reason       string
		attempts     string
		errorMessage string
	}{
		{
			name: "temporary failure is retried until it passes",
			fail: func(run int) error {
				if run < 3 {
					return errDatabaseUnavailable
				}

				return nil
			},
			applied: true,
			runs:    3,
		},
		{
			name:         "failure that does not go away is dead-lettered after the last attempt",
			fail:         func(int) error { return errDatabaseUnavailable },
			runs:         maxAttempts,
			reason:       messaging.DeadLetterReasonRetriesExhausted,
			attempts:     strconv.Itoa(maxAttempts),
			errorMessage: "database unavailable",
		},
		{
			name:         "permanent failure is dead-lettered without retries",
			fail:         func(int) error { return retry.Permanent(errUnknownAccount) },
			runs:         1,
			reason:       messaging.DeadLetterReasonPermanent,
			attempts:     "1",
			errorMessage: "unknown account",
		},
		{
			name:         "body that is not an event is dead-lettered without reaching the handler",
			body:         "not json",
			reason:       messaging.DeadLetterReasonPermanent,
			attempts:     "1",
			errorMessage: "invalid event envelope",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			brokers := testutil.KafkaBrokers(t)
			_, topic := newAggregate(t, brokers, 1)
			db := newServiceDB(t)
			publisher := newPublisher(t, brokers)

			before, subject, after := newEvent(t, "transfer-1"), newEvent(t, "transfer-1"), newEvent(t, "transfer-1")

			failing := toMessage(t, topic, subject)
			if tt.body != "" {
				failing.Value = []byte(tt.body)
			}

			require.NoError(t, publisher.Publish(t.Context(),
				toMessage(t, topic, before), failing, toMessage(t, topic, after)))

			var runs atomic.Int32

			handler := withRetry(t, inbox.Handler(db, consumerName,
				func(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
					// The effect is written before the failure, and must not survive it
					if err := recordEffect(ctx, tx, envelope); err != nil {
						return err
					}

					if envelope.EventID != subject.EventID {
						return nil
					}

					return tt.fail(int(runs.Add(1)))
				}), publisher)

			startConsumer(t, brokers, newGroup(), topic, handler)

			expected := eventIDs(before, after)
			if tt.applied {
				expected = eventIDs(before, subject, after)
			}

			// The message after the one under test is the last to be applied
			require.Eventually(t, func() bool {
				return countRows(t, db, "effects") == len(expected)
			}, waitTimeout, waitTick, "The consumer did not get past the message under test")

			assert.Equal(t, expected, appliedEvents(t, db), "The effects of the failed attempts are rolled back")
			assert.Equal(t, len(expected), countRows(t, db, "processed_messages"))
			assert.EqualValues(t, tt.runs, runs.Load())

			deadLetterTopic := messaging.DeadLetterTopic(topic)

			// The consumer handles one message at a time, so what it dead-lettered is there by now
			if tt.reason == "" {
				assert.Zero(t, topicSize(t, brokers, deadLetterTopic), "A message that passed is not dead-lettered")
				return
			}

			require.EqualValues(t, 1, topicSize(t, brokers, deadLetterTopic))

			deadLetters := record(t, brokers, deadLetterTopic)

			require.Eventually(t, func() bool {
				return len(deadLetters.received()) == 1
			}, waitTimeout, waitTick, "The dead-letter topic could not be read")

			// The message is there as it was published, with why it is there
			dead := deadLetters.received()[0]
			assert.Equal(t, failing.Key, dead.Key)
			assert.Equal(t, failing.Value, dead.Value)
			assert.Equal(t, subject.EventID, dead.Headers[events.HeaderEventID])
			assert.Equal(t, subject.Type, dead.Headers[events.HeaderEventType])
			assert.Equal(t, topic, dead.Headers[messaging.HeaderDeadLetterTopic])
			assert.Equal(t, tt.reason, dead.Headers[messaging.HeaderDeadLetterReason])
			assert.Equal(t, tt.attempts, dead.Headers[messaging.HeaderDeadLetterAttempts])
			assert.Contains(t, dead.Headers[messaging.HeaderDeadLetterError], tt.errorMessage)

			failedAt, err := time.Parse(time.RFC3339, dead.Headers[messaging.HeaderDeadLetterFailedAt])
			require.NoError(t, err)
			assert.WithinDuration(t, time.Now(), failedAt, 5*time.Minute)
		})
	}
}

// TestConsumer_EventRedeliveredAfterACrashIsAppliedOnce covers the window at-least-once delivery
// leaves open: the service dies after the database commit of an event and before its offset is
// committed. The broker delivers the event again to the service that comes back, and the inbox
// must turn it into a no-op.
func TestConsumer_EventRedeliveredAfterACrashIsAppliedOnce(t *testing.T) {
	t.Parallel()

	brokers := testutil.KafkaBrokers(t)
	_, topic := newAggregate(t, brokers, 1)
	db := newServiceDB(t)
	publisher := newPublisher(t, brokers)

	first, second, third := newEvent(t, "transfer-1"), newEvent(t, "transfer-1"), newEvent(t, "transfer-1")
	publishEvents(t, publisher, topic, first, second, third)

	apply := withRetry(t, inbox.Handler(db, consumerName, recordEffect), publisher)
	group := newGroup()

	errCrashed := errors.New("service crashed")

	crashing, err := kafka.NewSubscriber(kafka.Cluster{Brokers: brokers}, group, topic)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()

	// The second event is applied and committed to the database, but its offset never is
	err = crashing.Subscribe(ctx, func(ctx context.Context, message messaging.Message) error {
		if err := apply(ctx, message); err != nil {
			return err
		}

		if message.Headers[events.HeaderEventID] == second.EventID {
			return errCrashed
		}

		return nil
	})
	crashing.Close()

	require.ErrorIs(t, err, errCrashed)
	require.Equal(t, eventIDs(first, second), appliedEvents(t, db))

	// The service comes back as a new member of the group, and resumes after the last committed offset
	redelivered := &recorder{}

	startConsumer(t, brokers, group, topic, func(ctx context.Context, message messaging.Message) error {
		if err := apply(ctx, message); err != nil {
			return err
		}

		return redelivered.handle(ctx, message)
	})

	require.Eventually(t, func() bool {
		return len(redelivered.received()) == 2
	}, waitTimeout, waitTick, "The uncommitted events were not delivered again")

	assert.Equal(t, eventIDs(second, third), redelivered.receivedIDs(), "The second event is delivered again")
	assert.Equal(t, eventIDs(first, second, third), appliedEvents(t, db), "A redelivered event must not be applied again")
	assert.Equal(t, 3, countRows(t, db, "processed_messages"))
	assert.Zero(t, topicSize(t, brokers, messaging.DeadLetterTopic(topic)), "A duplicate is not a failure")
}

// TestConsumer_FailedMessageIsDeliveredAgainWhenTheConsumerStartsAgain covers the failure the
// retry policy does not absorb, such as a dead-letter topic that cannot be reached: the handler
// returns the error, the subscriber stops without committing the message, and messaging.Consume
// starts it again. Neither that message nor the ones behind it may be skipped.
func TestConsumer_FailedMessageIsDeliveredAgainWhenTheConsumerStartsAgain(t *testing.T) {
	t.Parallel()

	brokers := testutil.KafkaBrokers(t)
	_, topic := newAggregate(t, brokers, 1)
	db := newServiceDB(t)
	publisher := newPublisher(t, brokers)

	first, second, third := newEvent(t, "transfer-1"), newEvent(t, "transfer-1"), newEvent(t, "transfer-1")
	publishEvents(t, publisher, topic, first, second, third)

	apply := withRetry(t, inbox.Handler(db, consumerName, recordEffect), publisher)
	applied := &recorder{}

	// Only the goroutine of the consumer reads and writes it
	failed := false

	startConsumer(t, brokers, newGroup(), topic, func(ctx context.Context, message messaging.Message) error {
		if message.Headers[events.HeaderEventID] == second.EventID && !failed {
			failed = true
			return errors.New("broker unavailable")
		}

		if err := apply(ctx, message); err != nil {
			return err
		}

		return applied.handle(ctx, message)
	})

	assert.Eventually(t, func() bool {
		return len(applied.received()) == 3
	}, waitTimeout, waitTick, "The message that failed, or one behind it, was not delivered again")

	assert.Equal(t, eventIDs(first, second, third), appliedEvents(t, db))
	assert.Equal(t, 3, countRows(t, db, "processed_messages"))
	assert.Zero(t, topicSize(t, brokers, messaging.DeadLetterTopic(topic)))
}
