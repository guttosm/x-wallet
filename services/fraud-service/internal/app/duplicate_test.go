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
	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"github.com/jackc/pgx/v5/pgxpool"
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

// reissued returns the same event a number of times, each copy under an event id of its own: what
// a producer that publishes twice, or an operator who replays a topic by hand, delivers. The
// inbox has never seen them, so only the decision already taken can tell that they are old news.
func reissued(t *testing.T, times int, m messaging.Message) []messaging.Message {
	t.Helper()

	copies := make([]messaging.Message, 0, times)

	for range times {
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

// repeated returns the identical message a number of times: the same delivery, again.
func repeated(times int, m messaging.Message) []messaging.Message {
	copies := make([]messaging.Message, times)
	for i := range copies {
		copies[i] = m
	}

	return copies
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

// activity returns what the daily totals say an account moved: the amount and the number of transfers.
func activity(t *testing.T, pool *pgxpool.Pool, accountID string) (total int64, count int) {
	t.Helper()

	require.NoError(t, pool.QueryRow(context.Background(), `
		SELECT COALESCE(SUM(total_amount), 0)::BIGINT, COALESCE(SUM(transfer_count), 0)::INT
		FROM daily_totals WHERE account_id = $1`, accountID).Scan(&total, &count))

	return total, count
}

// A TransferRequested delivered once and then again and again: as the identical message, which
// the inbox drops, and under other event ids, which the decision already taken drops; one after
// the other and all at once. The database must stay, row by row, what the first delivery left.
//
// The limits of the env are R$ 100,00 a transfer, R$ 250,00 a day and 3 transfers in 10 minutes.
// The cases at the edge of a limit are the ones a second check would decide differently: a
// transfer that was approved as the last one that fits would be rejected if it were counted twice.
func TestSagaHandler_DuplicatedRequestLeavesTheStateOfTheFirst(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		earlier    []string
		amount     string
		wantStatus entity.DecisionStatus
		wantEvent  string
		wantTotal  int64
		wantCount  int
	}{
		{
			name:       "approved",
			amount:     "1500",
			wantStatus: entity.DecisionApproved, wantEvent: "FraudApproved", wantTotal: 1_500, wantCount: 1,
		},
		{
			name:       "approved at the edge of the daily limit",
			earlier:    []string{"10000", "10000"},
			amount:     "5000",
			wantStatus: entity.DecisionApproved, wantEvent: "FraudApproved", wantTotal: 25_000, wantCount: 3,
		},
		{
			name:       "approved at the edge of the velocity limit",
			earlier:    []string{"100", "100"},
			amount:     "100",
			wantStatus: entity.DecisionApproved, wantEvent: "FraudApproved", wantTotal: 300, wantCount: 3,
		},
		{
			name:       "rejected over the limit of a transfer",
			amount:     "10001",
			wantStatus: entity.DecisionRejected, wantEvent: "FraudRejected",
		},
		{
			name:       "rejected over the daily limit",
			earlier:    []string{"10000", "10000"},
			amount:     "5001",
			wantStatus: entity.DecisionRejected, wantEvent: "FraudRejected", wantTotal: 20_000, wantCount: 2,
		},
		{
			name:       "rejected by velocity",
			earlier:    []string{"100", "100", "100"},
			amount:     "100",
			wantStatus: entity.DecisionRejected, wantEvent: "FraudRejected", wantTotal: 300, wantCount: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSagaEnv(t)
			dlq := &deadLetters{}
			handle := env.handler(t, env.service, dlq)

			for _, amount := range tt.earlier {
				_, _, earlier := requested("acc-001", amount)
				deliverInOrder(t, handle, []messaging.Message{earlier})
			}

			transferID, _, delivery := requested("acc-001", tt.amount)
			deliverInOrder(t, handle, []messaging.Message{delivery})

			decision := env.decision(t, transferID)
			require.NotNil(t, decision)
			require.Equal(t, tt.wantStatus, decision.Status)
			require.Equal(t, []string{tt.wantEvent}, env.announced(t, transferID), "The decision is announced once")

			total, count := activity(t, env.pool, "acc-001")
			require.Equal(t, tt.wantTotal, total)
			require.Equal(t, tt.wantCount, count)

			once := testutil.Snapshot(t, env.pool)
			require.Len(t, once["fraud_decisions"], len(tt.earlier)+1, "One decision for each transfer")
			require.Len(t, once["outbox"], len(tt.earlier)+1, "One event for each decision")
			require.Len(t, once[inboxTable], len(tt.earlier)+1)

			// The identical message: the inbox knows its event id
			deliverInOrder(t, handle, repeated(duplicates, delivery))
			assert.Equal(t, once, testutil.Snapshot(t, env.pool), "The same message again, in a row, must not change anything")

			deliverAtOnce(t, handle, repeated(duplicates, delivery))
			assert.Equal(t, once, testutil.Snapshot(t, env.pool), "The same message again, at once, must not change anything")

			// The same request under other event ids: the transfer was decided, and is not judged again
			deliverInOrder(t, handle, reissued(t, duplicates, delivery))
			assertOnlyTheInboxGrew(t, once, testutil.Snapshot(t, env.pool), duplicates)

			deliverAtOnce(t, handle, reissued(t, duplicates, delivery))
			assertOnlyTheInboxGrew(t, once, testutil.Snapshot(t, env.pool), 2*duplicates)

			assert.Empty(t, dlq.sent(), "A duplicate is not an error")
		})
	}
}

// The first delivery of a TransferRequested racing its own copies, the identical message and
// other event ids alike, in a database that never saw the transfer: it is decided once, announced
// once and counted once, and what the race left is then what every later duplicate finds.
func TestSagaHandler_RequestRacingItsDuplicatesIsDecidedOnce(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	dlq := &deadLetters{}
	handle := env.handler(t, env.service, dlq)

	delivery := messaging.Message{Topic: transferTopic, Key: fixtureTransferID, Value: contracttest.Fixture(t, "TransferRequested", 1)}

	deliverAtOnce(t, handle, append(repeated(duplicates, delivery), reissued(t, duplicates, delivery)...))

	decision := env.decision(t, fixtureTransferID)
	require.NotNil(t, decision)
	assert.Equal(t, entity.DecisionApproved, decision.Status)
	assert.Equal(t, []string{"FraudApproved"}, env.announced(t, fixtureTransferID), "It is announced once")

	total, count := activity(t, env.pool, "acc-001")
	assert.EqualValues(t, 1500, total, "And counted once")
	assert.Equal(t, 1, count)

	raced := testutil.Snapshot(t, env.pool)
	assert.Len(t, raced["fraud_decisions"], 1)
	assert.Len(t, raced["daily_totals"], 1)
	assert.Len(t, raced["outbox"], 1)
	assert.Len(t, raced[inboxTable], 1+duplicates, "One inbox row for each event id")

	deliverInOrder(t, handle, repeated(duplicates, delivery))
	assert.Equal(t, raced, testutil.Snapshot(t, env.pool), "The same message again must not change anything")

	deliverAtOnce(t, handle, reissued(t, duplicates, delivery))
	assertOnlyTheInboxGrew(t, raced, testutil.Snapshot(t, env.pool), duplicates)

	assert.Empty(t, dlq.sent(), "A duplicate is not an error")
}
