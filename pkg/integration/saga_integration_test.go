package integration_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	fraudv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/fraud/v1"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSagaStep_ReactionGoesThroughTheOutboxOfTheConsumerOnce runs one step of a saga across two
// services, each with a database and a topic of its own, against real PostgreSQL and Kafka. The
// first service stores TransferRequested in its outbox and its relay publishes it. The second
// one consumes it through its inbox and, in the same transaction, stores FraudApproved in its own
// outbox, which its relay publishes back to the first service. Then every request is published
// again, and the second service must neither decide nor answer twice.
func TestSagaStep_ReactionGoesThroughTheOutboxOfTheConsumerOnce(t *testing.T) {
	t.Parallel()

	brokers := testutil.KafkaBrokers(t)

	transferType, transferTopic := newAggregate(t, brokers, 3)
	fraudType, fraudTopic := newAggregate(t, brokers, 3)

	transferDB, fraudDB := newServiceDB(t), newServiceDB(t)

	// The fraud service decides on a transfer and answers, in one transaction
	decide := withRetry(t, inbox.Handler(fraudDB, "fraud-service",
		func(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
			var requested transferv1.TransferRequested
			if err := envelope.DecodePayload(&requested); err != nil {
				return err
			}

			if err := recordEffect(ctx, tx, envelope); err != nil {
				return err
			}

			approved, err := events.New(envelope.Next(requested.GetTransferId()),
				&fraudv1.FraudApproved{TransferId: requested.GetTransferId()})
			if err != nil {
				return err
			}

			return outbox.Add(ctx, tx, fraudType, approved)
		}), newPublisher(t, brokers))

	// How many requests the fraud service handled, the duplicates included
	var handled atomic.Int64

	startConsumer(t, brokers, newGroup(), transferTopic, func(ctx context.Context, message messaging.Message) error {
		if err := decide(ctx, message); err != nil {
			return err
		}

		handled.Add(1)

		return nil
	})
	startRelay(t, fraudDB, brokers)

	// The transfer service applies the answers through its own inbox
	startConsumer(t, brokers, newGroup(), fraudTopic,
		withRetry(t, inbox.Handler(transferDB, "transfer-service", recordEffect), newPublisher(t, brokers)))
	startRelay(t, transferDB, brokers)

	answers := record(t, brokers, fraudTopic)

	const transfers = 5

	requests := make(map[string]*events.Envelope, transfers)

	for i := range transfers {
		request := newEvent(t, fmt.Sprintf("transfer-%d", i))
		requests[request.AggregateID] = request

		addToOutbox(t, transferDB, transferType, request)
	}

	require.Eventually(t, func() bool {
		return countRows(t, transferDB, "effects") == transfers && len(answers.received()) == transfers
	}, waitTimeout, waitTick, "The answers did not come back to the transfer service")

	// Each answer belongs to the flow of its request, and names it as its cause
	for _, message := range answers.received() {
		answer, err := events.Parse(message.Value)
		require.NoError(t, err)

		request, found := requests[answer.AggregateID]
		require.True(t, found, "Answer about an unknown transfer: %s", answer.AggregateID)

		assert.Equal(t, request.AggregateID, message.Key)
		assert.Equal(t, events.TypeOf(&fraudv1.FraudApproved{}), answer.Type)
		assert.Equal(t, request.CorrelationID, answer.CorrelationID)
		assert.Equal(t, request.SagaID, answer.SagaID)
		assert.Equal(t, request.EventID, answer.CausationID)
		assert.NotEqual(t, request.EventID, answer.EventID)

		var approved fraudv1.FraudApproved
		require.NoError(t, answer.DecodePayload(&approved))
		assert.Equal(t, request.AggregateID, approved.GetTransferId())
	}

	assert.Equal(t, transfers, countRows(t, fraudDB, "effects"))
	assert.Equal(t, transfers, countRows(t, fraudDB, "processed_messages"))
	assert.Equal(t, transfers, countRows(t, transferDB, "processed_messages"))

	// The consumers can be ahead of the relays, which mark a batch after the broker confirmed it
	require.Eventually(t, func() bool {
		return countRows(t, transferDB, "outbox WHERE published_at IS NULL") == 0 &&
			countRows(t, fraudDB, "outbox WHERE published_at IS NULL") == 0
	}, waitTimeout, waitTick, "Every event must be marked as published")

	// The relay of the transfer service published the requests but died before marking them:
	// every request goes out again
	_, err := transferDB.Exec(t.Context(), "UPDATE outbox SET published_at = NULL")
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return handled.Load() >= 2*transfers
	}, waitTimeout, waitTick, "The requests published again did not reach the fraud service")

	// The answer is written with the record of the request, so a duplicate request has no answer
	assert.Equal(t, transfers, countRows(t, fraudDB, "effects"), "A redelivered request must not be decided again")
	assert.Equal(t, transfers, countRows(t, fraudDB, "processed_messages"))
	assert.Equal(t, transfers, countRows(t, fraudDB, "outbox"), "A redelivered request must not be answered again")
	assert.Zero(t, countRows(t, fraudDB, "outbox WHERE published_at IS NULL"))
	assert.EqualValues(t, transfers, topicSize(t, brokers, fraudTopic))
	assert.Equal(t, transfers, countRows(t, transferDB, "effects"))
}
