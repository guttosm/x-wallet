package integration_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRelay_PublishesOnlyCommittedEventsOnceAndInAggregateOrder runs the relay against the real
// broker while the outbox is being written: a subscriber must read every committed event once,
// each aggregate in the order it wrote them, and nothing of the transactions that rolled back.
func TestRelay_PublishesOnlyCommittedEventsOnceAndInAggregateOrder(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		relays int
	}{
		{name: "one relay", relays: 1},
		{name: "two replicas share the outbox", relays: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			brokers := testutil.KafkaBrokers(t)
			aggregateType, topic := newAggregate(t, brokers, 3)
			db := newServiceDB(t)

			published := record(t, brokers, topic)

			for range tt.relays {
				startRelay(t, db, brokers)
			}

			const (
				aggregates   = 6
				perAggregate = 8
				total        = aggregates * perAggregate
			)

			// What each aggregate commits, in order, and what it writes in transactions that roll back
			var (
				written   = make(map[string][]string, aggregates)
				committed = make([][]*events.Envelope, aggregates)
				discarded = make([][]*events.Envelope, aggregates)
			)

			for a := range aggregates {
				aggregateID := fmt.Sprintf("transfer-%d", a)

				for range perAggregate {
					envelope := newEvent(t, aggregateID)
					committed[a] = append(committed[a], envelope)
					discarded[a] = append(discarded[a], newEvent(t, aggregateID))
					written[aggregateID] = append(written[aggregateID], envelope.EventID)
				}
			}

			// One writer per aggregate, as a service that changes an aggregate one transaction at a
			// time. They write while the relays publish
			errs := make([]error, aggregates)

			var wg sync.WaitGroup
			for a := range aggregates {
				wg.Go(func() {
					for i, envelope := range committed[a] {
						// A change that is rolled back takes its event with it
						if err := storeEvent(context.Background(), db, aggregateType, discarded[a][i], false); err != nil {
							errs[a] = err
							return
						}

						if err := storeEvent(context.Background(), db, aggregateType, envelope, true); err != nil {
							errs[a] = err
							return
						}
					}
				})
			}
			wg.Wait()

			for _, err := range errs {
				require.NoError(t, err)
			}

			require.Eventually(t, func() bool {
				return len(published.received()) >= total
			}, waitTimeout, waitTick, "Not every event reached the subscriber")

			// The subscriber can be ahead of the relay, which marks a batch after the broker confirmed it
			require.Eventually(t, func() bool {
				return countRows(t, db, "outbox WHERE published_at IS NULL") == 0
			}, waitTimeout, waitTick, "Every event must be marked as published")

			assert.Equal(t, total, countRows(t, db, "outbox WHERE published_at >= created_at"))

			// Nothing is pending, so nothing else is on its way to the topic
			assert.EqualValues(t, total, topicSize(t, brokers, topic),
				"Only the committed events are published, each of them once")

			received := make(map[string][]string, aggregates)

			for _, message := range published.received() {
				received[message.Key] = append(received[message.Key], message.Headers[events.HeaderEventID])

				assert.Equal(t, topic, message.Topic)
				assert.Equal(t, events.TypeOf(&transferv1.TransferRequested{}), message.Headers[events.HeaderEventType])

				// The body is the envelope that was stored
				envelope, err := events.Parse(message.Value)
				require.NoError(t, err)
				assert.Equal(t, message.Headers[events.HeaderEventID], envelope.EventID)
				assert.Equal(t, message.Key, envelope.AggregateID)
			}

			assert.Equal(t, written, received, "Events of an aggregate must arrive in the order they were written")
		})
	}
}
