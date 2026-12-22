package app_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// duplicates is how many times a delivery is repeated, in each of the ways it is repeated.
const duplicates = 10

// inboxTable is the one table a duplicate under another event id may write to: the inbox records
// every event id it sees, so it grows by one row a delivery. Every other table must stay as it was.
const inboxTable = "processed_messages"

// sagaOutcomes are the ways a saga ends, as the events this service receives, in order.
var sagaOutcomes = []struct {
	name   string
	events []string
	want   entity.TransferStatus
}{
	{name: "completed", events: []string{"FraudApproved", "AccountDebited", "AccountCredited"}, want: entity.TransferCompleted},
	{name: "rejected by fraud", events: []string{"FraudRejected"}, want: entity.TransferRejected},
	{name: "insufficient funds", events: []string{"FraudApproved", "InsufficientFunds"}, want: entity.TransferRejected},
	{name: "reversed", events: []string{"FraudApproved", "AccountDebited", "CreditFailed", "DebitReversed"}, want: entity.TransferReversed},
}

// assertOnlyTheInboxGrew checks what deliveries under new event ids may leave behind: one inbox
// row for each of them, next to the rows that were there, and every other table exactly as it was.
func assertOnlyTheInboxGrew(t *testing.T, before, after testutil.DatabaseState, deliveries int) {
	t.Helper()

	testutil.AssertOnlyTableGrew(t, before, after, inboxTable, deliveries)
}

// fixtureMessage is the fixture of an event as it comes off the topic of the service that publishes it.
func fixtureMessage(t *testing.T, event string) messaging.Message {
	t.Helper()

	topic := events.Topic(events.AggregateLedger)
	if strings.HasPrefix(event, "Fraud") {
		topic = events.Topic(events.AggregateFraud)
	}

	return message(t, topic, event)
}

// fixtureMessages is the fixture of each event, in the order given.
func fixtureMessages(t *testing.T, eventTypes []string) []messaging.Message {
	t.Helper()

	messages := make([]messaging.Message, 0, len(eventTypes))
	for _, event := range eventTypes {
		messages = append(messages, fixtureMessage(t, event))
	}

	return messages
}

// reissued returns the same events under new event ids: what a producer that publishes twice, or
// an operator who replays a topic by hand, delivers. The inbox has never seen them, so only what
// the transfer already went through can tell that they are old news.
func reissued(t *testing.T, messages ...messaging.Message) []messaging.Message {
	t.Helper()

	copies := make([]messaging.Message, 0, len(messages))

	for _, m := range messages {
		var envelope map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(m.Value, &envelope))

		eventID, err := json.Marshal(uuid.NewString())
		require.NoError(t, err)

		envelope["event_id"] = eventID

		value, err := json.Marshal(envelope)
		require.NoError(t, err)

		copies = append(copies, messaging.Message{Topic: m.Topic, Key: m.Key, Value: value})
	}

	return copies
}

// repeated returns the messages a number of times over, in their order: the same deliveries, again.
func repeated(times int, messages ...messaging.Message) []messaging.Message {
	all := make([]messaging.Message, 0, times*len(messages))
	for range times {
		all = append(all, messages...)
	}

	return all
}

// reissuedTimes returns the messages a number of times over, each copy under an event id of its own.
func reissuedTimes(t *testing.T, times int, messages ...messaging.Message) []messaging.Message {
	t.Helper()

	return reissued(t, repeated(times, messages...)...)
}

// deliverInOrder hands the messages to the consumer one after the other.
func deliverInOrder(t *testing.T, handle messaging.Handler, messages []messaging.Message) {
	t.Helper()

	for i, m := range messages {
		require.NoError(t, handle(context.Background(), m), "Delivery %d", i)
	}
}

// deliverAtOnce hands the messages to the consumer all at the same moment, as replicas that were
// each given a copy would.
func deliverAtOnce(t *testing.T, handle messaging.Handler, messages []messaging.Message) {
	t.Helper()

	var wg sync.WaitGroup

	errs := make([]error, len(messages))
	start := make(chan struct{})

	for i, m := range messages {
		wg.Go(func() {
			<-start

			errs[i] = handle(context.Background(), m)
		})
	}

	close(start)
	wg.Wait()

	for i, err := range errs {
		require.NoError(t, err, "Delivery %d", i)
	}
}

// outlineOf is what the transfer of a database went through, without the moments it happened at:
// the part of the state by which two databases can be compared.
func outlineOf(env *sagaEnv) []string {
	transfer := env.transfer()

	outline := []string{fmt.Sprintf("%s v%d %q", transfer.Status, transfer.Version, transfer.FailureReason)}
	for _, transition := range transfer.Transitions {
		outline = append(outline, fmt.Sprintf("%s -> %s %q", transition.From, transition.To, transition.Reason))
	}

	return outline
}

// Every event this service consumes, delivered once and then again and again: as the identical
// message, which the inbox drops, and as the same news under other event ids, which the state
// machine drops; one after the other and all at once. The database must stay, row by row, what
// the first delivery left. A second database, where the first delivery raced its copies, must
// have taken the transfer through the same steps.
func TestSagaHandler_DuplicatedEventLeavesTheStateOfTheFirst(t *testing.T) {
	t.Parallel()

	tests := []struct {
		event       string
		earlier     []string
		wantStatus  entity.TransferStatus
		wantVersion int
		wantReason  string
	}{
		{event: "FraudApproved", wantStatus: entity.TransferFraudApproved, wantVersion: 2},
		{event: "FraudRejected", wantStatus: entity.TransferRejected, wantVersion: 2, wantReason: "daily limit exceeded"},
		{event: "AccountDebited", earlier: []string{"FraudApproved"}, wantStatus: entity.TransferDebited, wantVersion: 3},
		{
			event: "InsufficientFunds", earlier: []string{"FraudApproved"},
			wantStatus: entity.TransferRejected, wantVersion: 3, wantReason: "insufficient funds",
		},
		{
			event: "AccountCredited", earlier: []string{"FraudApproved", "AccountDebited"},
			wantStatus: entity.TransferCompleted, wantVersion: 4,
		},
		{
			event: "CreditFailed", earlier: []string{"FraudApproved", "AccountDebited"},
			wantStatus: entity.TransferCompensating, wantVersion: 4, wantReason: "destination account is blocked",
		},
		{
			event: "DebitReversed", earlier: []string{"FraudApproved", "AccountDebited", "CreditFailed"},
			wantStatus: entity.TransferReversed, wantVersion: 5, wantReason: "destination account is blocked",
		},
	}

	for _, tt := range tests {
		t.Run(tt.event, func(t *testing.T) {
			t.Parallel()

			env := newSagaEnv(t)
			handle := env.handler(env.service)
			delivery := fixtureMessage(t, tt.event)

			deliverInOrder(t, handle, fixtureMessages(t, tt.earlier))
			deliverInOrder(t, handle, []messaging.Message{delivery})

			transfer := env.transfer()
			require.Equal(t, tt.wantStatus, transfer.Status)
			require.Equal(t, tt.wantVersion, transfer.Version)
			require.Equal(t, tt.wantReason, transfer.FailureReason)

			once := testutil.Snapshot(t, env.pool)
			require.Len(t, once["transfers"], 1)
			require.Len(t, once["transfer_transitions"], tt.wantVersion, "One transition for each version")
			require.Len(t, once[inboxTable], len(tt.earlier)+1)
			// The consumer announces the end of a saga, once, and nothing else
			wantAnnounced := 0
			if tt.wantStatus == entity.TransferCompleted || tt.wantStatus == entity.TransferReversed {
				wantAnnounced = 1
			}
			require.Len(t, once["outbox"], wantAnnounced, "The end of the saga is announced once")

			// The identical message: the inbox knows its event id
			deliverInOrder(t, handle, repeated(duplicates, delivery))
			assert.Equal(t, once, testutil.Snapshot(t, env.pool), "The same message again, in a row, must not change anything")

			deliverAtOnce(t, handle, repeated(duplicates, delivery))
			assert.Equal(t, once, testutil.Snapshot(t, env.pool), "The same message again, at once, must not change anything")

			// The same news under other event ids: the transfer is already where the event takes it
			deliverInOrder(t, handle, reissuedTimes(t, duplicates, delivery))
			assertOnlyTheInboxGrew(t, once, testutil.Snapshot(t, env.pool), duplicates)

			deliverAtOnce(t, handle, reissuedTimes(t, duplicates, delivery))
			assertOnlyTheInboxGrew(t, once, testutil.Snapshot(t, env.pool), 2*duplicates)

			assert.Empty(t, env.dlq.sent(), "A duplicate is not an error")

			// The first delivery racing its own copies, in a database that never saw the event
			raced := newSagaEnv(t)
			race := raced.handler(raced.service)

			deliverInOrder(t, race, fixtureMessages(t, tt.earlier))
			deliverAtOnce(t, race, append(repeated(duplicates, delivery), reissuedTimes(t, duplicates, delivery)...))

			assert.Equal(t, outlineOf(env), outlineOf(raced), "Copies delivered at once move the transfer as one delivery does")
			assert.Equal(t, len(tt.earlier)+1+duplicates, raced.processed(), "One inbox row for each event id")
			assert.Empty(t, raced.dlq.sent(), "A duplicate is not an error")
		})
	}
}

// A saga that already ended, with all of its events delivered again: the identical messages in
// their order, the same events under other event ids in their order, and then both kinds at once,
// in whatever order the scheduler picks. The database must stay what the saga left.
func TestSagaHandler_ReplayedSagaLeavesTheStateOfTheFirst(t *testing.T) {
	t.Parallel()

	for _, tt := range sagaOutcomes {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSagaEnv(t)
			handle := env.handler(env.service)
			saga := fixtureMessages(t, tt.events)

			deliverInOrder(t, handle, saga)
			require.Equal(t, tt.want, env.transfer().Status)

			once := testutil.Snapshot(t, env.pool)

			deliverInOrder(t, handle, repeated(duplicates, saga...))
			assert.Equal(t, once, testutil.Snapshot(t, env.pool), "The same messages again must not change anything")

			deliverInOrder(t, handle, reissuedTimes(t, duplicates, saga...))
			assertOnlyTheInboxGrew(t, once, testutil.Snapshot(t, env.pool), duplicates*len(saga))

			deliverAtOnce(t, handle, append(repeated(duplicates, saga...), reissuedTimes(t, duplicates, saga...)...))
			assertOnlyTheInboxGrew(t, once, testutil.Snapshot(t, env.pool), 2*duplicates*len(saga))

			assert.Empty(t, env.dlq.sent(), "A duplicate is not an error")
		})
	}
}

// A saga whose events are duplicated while it is still running: after each event, everything
// delivered so far arrives again and again, as the identical messages and under other event ids.
// The transfer must go through the same steps, and end in the same state, as the transfer of a
// database where each event was delivered once.
func TestSagaHandler_SagaDuplicatedAlongTheWayEndsAsDeliveredOnce(t *testing.T) {
	t.Parallel()

	for _, tt := range sagaOutcomes {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			saga := fixtureMessages(t, tt.events)

			clean := newSagaEnv(t)
			deliverInOrder(t, clean.handler(clean.service), saga)
			require.Equal(t, tt.want, clean.transfer().Status)

			noisy := newSagaEnv(t)
			handle := noisy.handler(noisy.service)

			for i := range saga {
				deliverInOrder(t, handle, saga[i:i+1])

				soFar := saga[:i+1]
				deliverInOrder(t, handle, repeated(duplicates, soFar...))
				deliverInOrder(t, handle, reissuedTimes(t, duplicates, soFar...))
			}

			assert.Equal(t, outlineOf(clean), outlineOf(noisy), "Duplicates along the way must not change what the transfer goes through")
			assert.Len(t, testutil.Snapshot(t, noisy.pool)["outbox"], len(testutil.Snapshot(t, clean.pool)["outbox"]),
				"Duplicates along the way announce the end of the saga no more than a clean run")
			assert.Empty(t, noisy.dlq.sent(), "A duplicate is not an error")
		})
	}
}
