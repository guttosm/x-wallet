package app_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// duplicates is how many times a delivery is repeated, in each of the ways it is repeated.
const duplicates = 10

// inboxTable is the one table a duplicate under another event id may write to: the inbox records
// every event id it sees, so it grows by one row a delivery. Every other table must stay as it was.
const inboxTable = "processed_messages"

// assertOnlyTheInboxGrew checks what deliveries under new event ids may leave behind: one inbox
// row for each of them, next to the rows that were there, and every other table exactly as it was.
func assertOnlyTheInboxGrew(t *testing.T, before, after testutil.DatabaseState, deliveries int) {
	t.Helper()

	testutil.AssertOnlyTableGrew(t, before, after, inboxTable, deliveries)
}

// ledgerDelivery is a message and the consumer of the ledger that reads its topic.
type ledgerDelivery struct {
	handle  messaging.Handler
	message messaging.Message
}

// reissued returns the same deliveries under new event ids: what a producer that publishes twice,
// or an operator who replays a topic by hand, delivers. The inbox has never seen them, so only
// what the books already hold can tell that they are old news.
func reissued(t *testing.T, deliveries ...ledgerDelivery) []ledgerDelivery {
	t.Helper()

	copies := make([]ledgerDelivery, 0, len(deliveries))

	for _, d := range deliveries {
		var envelope map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(d.message.Value, &envelope))

		eventID, err := json.Marshal(uuid.NewString())
		require.NoError(t, err)

		envelope["event_id"] = eventID

		value, err := json.Marshal(envelope)
		require.NoError(t, err)

		copies = append(copies, ledgerDelivery{
			handle:  d.handle,
			message: messaging.Message{Topic: d.message.Topic, Key: d.message.Key, Value: value},
		})
	}

	return copies
}

// repeated returns the deliveries a number of times over, in their order: the same messages, again.
func repeated(times int, deliveries ...ledgerDelivery) []ledgerDelivery {
	all := make([]ledgerDelivery, 0, times*len(deliveries))
	for range times {
		all = append(all, deliveries...)
	}

	return all
}

// reissuedTimes returns the deliveries a number of times over, each copy under an event id of its own.
func reissuedTimes(t *testing.T, times int, deliveries ...ledgerDelivery) []ledgerDelivery {
	t.Helper()

	return reissued(t, repeated(times, deliveries...)...)
}

// deliverInOrder hands each message to its consumer, one after the other.
func deliverInOrder(t *testing.T, deliveries []ledgerDelivery) {
	t.Helper()

	for i, d := range deliveries {
		require.NoError(t, d.handle(context.Background(), d.message), "Delivery %d", i)
	}
}

// deliverAtOnce hands each message to its consumer, all at the same moment, as replicas that were
// each given a copy would.
func deliverAtOnce(t *testing.T, deliveries []ledgerDelivery) {
	t.Helper()

	var wg sync.WaitGroup

	errs := make([]error, len(deliveries))
	start := make(chan struct{})

	for i, d := range deliveries {
		wg.Go(func() {
			<-start

			errs[i] = d.handle(context.Background(), d.message)
		})
	}

	close(start)
	wg.Wait()

	for i, err := range errs {
		require.NoError(t, err, "Delivery %d", i)
	}
}

// ledgerRun is one database taking the fixture transfer, 1500 from acc-001 to acc-002, through
// the two consumers of the ledger.
type ledgerRun struct {
	env             *sagaEnv
	dlq             *deadLetters
	recordTransfers messaging.Handler
	applySteps      messaging.Handler
}

// newLedgerRun opens the two accounts of the fixture transfer in a database of its own.
func newLedgerRun(t *testing.T, sourceFunds int64, destination entity.AccountStatus) *ledgerRun {
	t.Helper()

	env := newSagaEnv(t)
	dlq := &deadLetters{}
	recordTransfers, applySteps := env.handlers(t, dlq)

	env.seed(t, "acc-001", entity.AccountActive, sourceFunds)
	env.seed(t, "acc-002", destination, 0)

	return &ledgerRun{env: env, dlq: dlq, recordTransfers: recordTransfers, applySteps: applySteps}
}

// delivery returns the event of a type about the fixture transfer, with the consumer that reads
// it. What the other services publish comes from the fixtures. What the ledger publishes comes
// from its own outbox, as the relay hands it back: the ledger consumes its own events.
func (r *ledgerRun) delivery(t *testing.T, event string) ledgerDelivery {
	t.Helper()

	switch event {
	case "TransferRequested":
		return ledgerDelivery{
			handle:  r.recordTransfers,
			message: messaging.Message{Topic: transferTopic, Key: fixtureTransferID, Value: contracttest.Fixture(t, event, 1)},
		}
	case "FraudApproved":
		return ledgerDelivery{
			handle:  r.applySteps,
			message: messaging.Message{Topic: fraudTopic, Key: fixtureTransferID, Value: contracttest.Fixture(t, event, 1)},
		}
	default:
		return ledgerDelivery{handle: r.applySteps, message: r.env.published(t, fixtureTransferID, event)}
	}
}

// deliverOnce delivers the events of the given types once each, in order, and returns the deliveries.
func (r *ledgerRun) deliverOnce(t *testing.T, eventTypes ...string) []ledgerDelivery {
	t.Helper()

	deliveries := make([]ledgerDelivery, 0, len(eventTypes))

	for _, event := range eventTypes {
		d := r.delivery(t, event)
		deliverInOrder(t, []ledgerDelivery{d})

		deliveries = append(deliveries, d)
	}

	return deliveries
}

// runSaga delivers every event of the saga in order: the request, the approval, and then each
// event the ledger announces, fed back to it until it announces nothing new. After each event,
// everything delivered so far is delivered again, the given number of rounds. It returns the
// deliveries of the saga, once each.
func (r *ledgerRun) runSaga(t *testing.T, rounds int) []ledgerDelivery {
	t.Helper()

	var saga []ledgerDelivery

	deliver := func(event string) {
		saga = append(saga, r.deliverOnce(t, event)...)
		deliverInOrder(t, repeated(rounds, saga...))
	}

	deliver("TransferRequested")
	deliver("FraudApproved")

	for fed := 0; fed < len(r.env.announced(t, fixtureTransferID)); fed++ {
		deliver(r.env.announced(t, fixtureTransferID)[fed])
	}

	return saga
}

// steps returns the steps of the saga that wrote a journal entry, oldest first.
func (r *ledgerRun) steps(t *testing.T) []string {
	t.Helper()

	rows, err := r.env.pool.Query(context.Background(),
		"SELECT step FROM journal_entries WHERE saga_id = $1 ORDER BY created_at, id", fixtureTransferID)
	require.NoError(t, err)

	steps, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)

	return steps
}

// balances returns the balance of every account of the ledger.
func (r *ledgerRun) balances(t *testing.T) map[string]int64 {
	t.Helper()

	rows, err := r.env.pool.Query(context.Background(), "SELECT account_id, balance FROM account_balances")
	require.NoError(t, err)

	balances := map[string]int64{}

	var (
		accountID string
		balance   int64
	)

	_, err = pgx.ForEachRow(rows, []any{&accountID, &balance}, func() error {
		balances[accountID] = balance
		return nil
	})
	require.NoError(t, err)

	return balances
}

// ledgerOutline is what a saga left in the ledger, without the ids and the moments of its rows:
// the part of the state by which two databases can be compared.
type ledgerOutline struct {
	Announced []string
	Steps     []string
	Balances  map[string]int64
	Handled   int
}

// outline reads what the saga of the fixture transfer left.
func (r *ledgerRun) outline(t *testing.T) ledgerOutline {
	t.Helper()

	return ledgerOutline{
		Announced: r.env.announced(t, fixtureTransferID),
		Steps:     r.steps(t),
		Balances:  r.balances(t),
		Handled:   len(testutil.Snapshot(t, r.env.pool)[inboxTable]),
	}
}

// Every step of the saga, delivered once and then again and again: as the identical message,
// which the inbox drops, and as the same event under other event ids, which the entry the step
// already wrote drops; one after the other and all at once. The database must stay, row by row,
// what the first delivery left: one entry for the step, the balances it made, one event.
//
// The accounts start with 10000 in acc-001, taken from cash:BRL, and nothing in acc-002.
func TestHandlers_DuplicatedStepLeavesTheStateOfTheFirst(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		destination   entity.AccountStatus
		earlier       []string
		event         string
		wantAnnounced []string
		wantSteps     []string
		wantBalances  map[string]int64
	}{
		{
			name:          "TransferRequested records the transfer",
			destination:   entity.AccountActive,
			event:         "TransferRequested",
			wantAnnounced: []string{},
			wantSteps:     []string{},
			wantBalances:  map[string]int64{"acc-001": 10_000, "acc-002": 0, "cash:BRL": -10_000},
		},
		{
			name:          "FraudApproved debits the source",
			destination:   entity.AccountActive,
			earlier:       []string{"TransferRequested"},
			event:         "FraudApproved",
			wantAnnounced: []string{"AccountDebited"},
			wantSteps:     []string{entity.StepDebit},
			wantBalances:  map[string]int64{"acc-001": 8_500, "acc-002": 0, "cash:BRL": -10_000, "transit:BRL": 1_500},
		},
		{
			name:          "AccountDebited credits the destination",
			destination:   entity.AccountActive,
			earlier:       []string{"TransferRequested", "FraudApproved"},
			event:         "AccountDebited",
			wantAnnounced: []string{"AccountDebited", "AccountCredited"},
			wantSteps:     []string{entity.StepDebit, entity.StepCredit},
			wantBalances:  map[string]int64{"acc-001": 8_500, "acc-002": 1_500, "cash:BRL": -10_000, "transit:BRL": 0},
		},
		{
			name:          "CreditFailed reverses the debit",
			destination:   entity.AccountBlocked,
			earlier:       []string{"TransferRequested", "FraudApproved", "AccountDebited"},
			event:         "CreditFailed",
			wantAnnounced: []string{"AccountDebited", "CreditFailed", "DebitReversed"},
			wantSteps:     []string{entity.StepDebit, entity.StepReversal},
			wantBalances:  map[string]int64{"acc-001": 10_000, "acc-002": 0, "cash:BRL": -10_000, "transit:BRL": 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run := newLedgerRun(t, 10_000, tt.destination)

			run.deliverOnce(t, tt.earlier...)
			step := run.deliverOnce(t, tt.event)[0]

			require.Equal(t, tt.wantAnnounced, run.env.announced(t, fixtureTransferID))
			require.Equal(t, tt.wantSteps, run.steps(t))
			require.Equal(t, tt.wantBalances, run.balances(t))

			once := testutil.Snapshot(t, run.env.pool)
			require.Len(t, once["transfers"], 1)
			require.Len(t, once["outbox"], len(tt.wantAnnounced), "One event for each step that ran")
			require.Len(t, once[inboxTable], len(tt.earlier)+1)

			// The identical message: the inbox knows its event id
			deliverInOrder(t, repeated(duplicates, step))
			assert.Equal(t, once, testutil.Snapshot(t, run.env.pool), "The same message again, in a row, must not change anything")

			deliverAtOnce(t, repeated(duplicates, step))
			assert.Equal(t, once, testutil.Snapshot(t, run.env.pool), "The same message again, at once, must not change anything")

			// The same event under other event ids: the step already wrote its entry
			deliverInOrder(t, reissuedTimes(t, duplicates, step))
			assertOnlyTheInboxGrew(t, once, testutil.Snapshot(t, run.env.pool), duplicates)

			deliverAtOnce(t, reissuedTimes(t, duplicates, step))
			assertOnlyTheInboxGrew(t, once, testutil.Snapshot(t, run.env.pool), 2*duplicates)

			assert.Empty(t, run.dlq.sent(), "A duplicate is not an error")
		})
	}
}

// A saga that already ended, with every one of its events delivered again, the ones the ledger
// published and read back included: the identical messages in their order, the same events under
// other event ids in their order, and then both kinds at once, in whatever order the scheduler
// picks. No money may move and nothing may be published: the database stays what the saga left.
func TestHandlers_ReplayedSagaLeavesTheStateOfTheFirst(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		destination   entity.AccountStatus
		wantAnnounced []string
		wantBalances  map[string]int64
	}{
		{
			name:          "completed",
			destination:   entity.AccountActive,
			wantAnnounced: []string{"AccountDebited", "AccountCredited"},
			wantBalances:  map[string]int64{"acc-001": 8_500, "acc-002": 1_500, "cash:BRL": -10_000, "transit:BRL": 0},
		},
		{
			name:          "reversed for a blocked destination",
			destination:   entity.AccountBlocked,
			wantAnnounced: []string{"AccountDebited", "CreditFailed", "DebitReversed"},
			wantBalances:  map[string]int64{"acc-001": 10_000, "acc-002": 0, "cash:BRL": -10_000, "transit:BRL": 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run := newLedgerRun(t, 10_000, tt.destination)
			saga := run.runSaga(t, 0)

			require.Equal(t, tt.wantAnnounced, run.env.announced(t, fixtureTransferID))
			require.Equal(t, tt.wantBalances, run.balances(t))
			require.Len(t, saga, 2+len(tt.wantAnnounced), "The request, the approval and what the ledger announced")

			once := testutil.Snapshot(t, run.env.pool)

			deliverInOrder(t, repeated(duplicates, saga...))
			assert.Equal(t, once, testutil.Snapshot(t, run.env.pool), "The same messages again must not change anything")

			deliverInOrder(t, reissuedTimes(t, duplicates, saga...))
			assertOnlyTheInboxGrew(t, once, testutil.Snapshot(t, run.env.pool), duplicates*len(saga))

			deliverAtOnce(t, append(repeated(duplicates, saga...), reissuedTimes(t, duplicates, saga...)...))
			assertOnlyTheInboxGrew(t, once, testutil.Snapshot(t, run.env.pool), 2*duplicates*len(saga))

			assert.Empty(t, run.dlq.sent(), "A duplicate is not an error")
		})
	}
}

// A saga whose messages are redelivered while it is still running: after each event, every
// message delivered so far arrives again and again. The ledger must write the same entries,
// reach the same balances and announce the same events as the ledger of a database where each
// message was delivered once.
func TestHandlers_SagaRedeliveredAlongTheWayEndsAsDeliveredOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		sourceFunds   int64
		destination   entity.AccountStatus
		wantAnnounced []string
	}{
		{
			name:          "completed",
			sourceFunds:   10_000,
			destination:   entity.AccountActive,
			wantAnnounced: []string{"AccountDebited", "AccountCredited"},
		},
		{
			name:          "insufficient funds",
			sourceFunds:   1_000,
			destination:   entity.AccountActive,
			wantAnnounced: []string{"InsufficientFunds"},
		},
		{
			name:          "reversed for a blocked destination",
			sourceFunds:   10_000,
			destination:   entity.AccountBlocked,
			wantAnnounced: []string{"AccountDebited", "CreditFailed", "DebitReversed"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clean := newLedgerRun(t, tt.sourceFunds, tt.destination)
			clean.runSaga(t, 0)
			require.Equal(t, tt.wantAnnounced, clean.env.announced(t, fixtureTransferID))

			noisy := newLedgerRun(t, tt.sourceFunds, tt.destination)
			noisy.runSaga(t, duplicates)

			assert.Equal(t, clean.outline(t), noisy.outline(t), "Redeliveries along the way must not change what the ledger does")
			assert.Empty(t, noisy.dlq.sent(), "A duplicate is not an error")
		})
	}
}

// A debit that is refused, for an account short of funds, is answered once for each event id.
// The identical FraudApproved is dropped by the inbox, however many times it comes. Under another
// event id it is judged again and InsufficientFunds is published again: a refusal writes no
// entry, so nothing tells the ledger it already answered. This is the limit "A refused debit can
// be answered twice" of docs/ledger.md, pinned here as it is documented. The books are untouched
// either way.
func TestSagaHandler_RefusedDebitIsAnsweredOnceForEachEventID(t *testing.T) {
	t.Parallel()

	run := newLedgerRun(t, 1_000, entity.AccountActive)

	run.deliverOnce(t, "TransferRequested")
	approval := run.deliverOnce(t, "FraudApproved")[0]

	require.Equal(t, []string{"InsufficientFunds"}, run.env.announced(t, fixtureTransferID))
	require.Empty(t, run.steps(t), "A refused debit writes no entry")

	once := testutil.Snapshot(t, run.env.pool)

	deliverInOrder(t, repeated(duplicates, approval))
	assert.Equal(t, once, testutil.Snapshot(t, run.env.pool), "The same message again, in a row, must not change anything")

	deliverAtOnce(t, repeated(duplicates, approval))
	assert.Equal(t, once, testutil.Snapshot(t, run.env.pool), "The same message again, at once, must not change anything")

	// Known limit: under another event id the debit is judged again, and answered again
	deliverInOrder(t, reissuedTimes(t, duplicates, approval))

	after := testutil.Snapshot(t, run.env.pool)
	assert.Equal(t, once.Without("outbox", inboxTable), after.Without("outbox", inboxTable), "The books are untouched")
	assert.Equal(t, repeatedTypes(1+duplicates, "InsufficientFunds"), run.env.announced(t, fixtureTransferID),
		"One answer for the first event and one for each new event id")
	assert.Subset(t, after["outbox"], once["outbox"], "The first answer is left as it was")
	assert.Len(t, after[inboxTable], len(once[inboxTable])+duplicates)
	assert.Empty(t, run.dlq.sent())
}

// A credit that is refused, for a blocked destination, behaves like the refused debit until the
// debit is reversed: the identical AccountDebited is dropped by the inbox, and under another
// event id it is judged again and CreditFailed is published again, since the refusal wrote no
// entry. docs/ledger.md lists this limit for the debit only. However many CreditFailed there are,
// the debit is reversed once, and once it is reversed an AccountDebited is answered no more.
func TestSagaHandler_RefusedCreditIsAnsweredOnceForEachEventIDAndReversedOnce(t *testing.T) {
	t.Parallel()

	run := newLedgerRun(t, 10_000, entity.AccountBlocked)

	run.deliverOnce(t, "TransferRequested", "FraudApproved")
	debited := run.deliverOnce(t, "AccountDebited")[0]

	require.Equal(t, []string{"AccountDebited", "CreditFailed"}, run.env.announced(t, fixtureTransferID))
	require.Equal(t, []string{entity.StepDebit}, run.steps(t), "A refused credit writes no entry")

	once := testutil.Snapshot(t, run.env.pool)

	deliverInOrder(t, repeated(duplicates, debited))
	assert.Equal(t, once, testutil.Snapshot(t, run.env.pool), "The same message again, in a row, must not change anything")

	deliverAtOnce(t, repeated(duplicates, debited))
	assert.Equal(t, once, testutil.Snapshot(t, run.env.pool), "The same message again, at once, must not change anything")

	// Before the reversal, under another event id the credit is judged again, and answered again
	deliverInOrder(t, reissuedTimes(t, duplicates, debited))

	refused := testutil.Snapshot(t, run.env.pool)
	assert.Equal(t, once.Without("outbox", inboxTable), refused.Without("outbox", inboxTable), "The books are untouched")
	assert.Equal(t, append([]string{"AccountDebited"}, repeatedTypes(1+duplicates, "CreditFailed")...),
		run.env.announced(t, fixtureTransferID), "One answer for the first event and one for each new event id")
	assert.Subset(t, refused["outbox"], once["outbox"], "The first answer is left as it was")

	// Every CreditFailed asks for the reversal, and the debit is reversed once
	failures := run.publishedAll(t, "CreditFailed")
	require.Len(t, failures, 1+duplicates)

	deliverAtOnce(t, failures)

	assert.Equal(t, []string{entity.StepDebit, entity.StepReversal}, run.steps(t))
	assert.Equal(t, map[string]int64{"acc-001": 10_000, "acc-002": 0, "cash:BRL": -10_000, "transit:BRL": 0}, run.balances(t))
	assert.Equal(t, append(append([]string{"AccountDebited"}, repeatedTypes(1+duplicates, "CreditFailed")...), "DebitReversed"),
		run.env.announced(t, fixtureTransferID), "The reversal is announced once")

	// After the reversal the saga is over: an AccountDebited is old news under any event id
	reversed := testutil.Snapshot(t, run.env.pool)

	deliverInOrder(t, repeated(duplicates, debited))
	assert.Equal(t, reversed, testutil.Snapshot(t, run.env.pool))

	deliverAtOnce(t, reissuedTimes(t, duplicates, debited))
	assertOnlyTheInboxGrew(t, reversed, testutil.Snapshot(t, run.env.pool), duplicates)

	assert.Empty(t, run.dlq.sent())
}

// publishedAll returns every event of a type waiting in the outbox about the fixture transfer,
// oldest first, as the relay would hand them back to the ledger.
func (r *ledgerRun) publishedAll(t *testing.T, eventType string) []ledgerDelivery {
	t.Helper()

	rows, err := r.env.pool.Query(context.Background(), `
		SELECT payload FROM outbox
		WHERE aggregate_id = $1 AND event_type = $2
		ORDER BY created_at, id`, fixtureTransferID, eventType)
	require.NoError(t, err)

	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	require.NoError(t, err)

	deliveries := make([]ledgerDelivery, 0, len(payloads))
	for _, payload := range payloads {
		deliveries = append(deliveries, ledgerDelivery{
			handle:  r.applySteps,
			message: messaging.Message{Topic: ledgerTopic, Key: fixtureTransferID, Value: payload},
		})
	}

	return deliveries
}

// repeatedTypes is an event type a number of times: what the outbox lists when it was announced that often.
func repeatedTypes(times int, eventType string) []string {
	types := make([]string, times)
	for i := range types {
		types[i] = eventType
	}

	return types
}
