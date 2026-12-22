package httpapi_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// How many times a request is sent again: one after the other, and all at once.
const (
	sequentialDuplicates = 10
	concurrentDuplicates = 20
)

// anotherBody is a valid transfer that is not the one of validBody.
const anotherBody = `{"from":"acc-001","to":"acc-002","amount":320,"currency":"BRL"}`

// sendInOrder sends the same POST /transfers a number of times, each after the answer of the one before.
func sendInOrder(a *api, key, body string, times int) []*httptest.ResponseRecorder {
	recorders := make([]*httptest.ResponseRecorder, times)
	for i := range recorders {
		recorders[i] = a.do(http.MethodPost, "/transfers", key, body)
	}

	return recorders
}

// sendAtOnce sends the same POST /transfers a number of times, all released at the same moment.
func sendAtOnce(a *api, key, body string, times int) []*httptest.ResponseRecorder {
	var wg sync.WaitGroup

	recorders := make([]*httptest.ResponseRecorder, times)
	start := make(chan struct{})

	for i := range recorders {
		wg.Go(func() {
			<-start

			recorders[i] = a.do(http.MethodPost, "/transfers", key, body)
		})
	}

	close(start)
	wg.Wait()

	return recorders
}

// assertReplaysOf checks that every repeat was answered with the first response, and says so.
func assertReplaysOf(t *testing.T, first *httptest.ResponseRecorder, repeats []*httptest.ResponseRecorder) {
	t.Helper()

	for i, repeat := range repeats {
		assert.Equal(t, first.Code, repeat.Code, "Repeat %d", i)
		assert.Equal(t, first.Body.String(), repeat.Body.String(), "Repeat %d gets the body of the first response", i)
		assert.Equal(t, first.Header().Get("Location"), repeat.Header().Get("Location"), "Repeat %d", i)
		assert.Equal(t, "true", repeat.Header().Get(idempotency.ReplayedHeader), "Repeat %d is marked as a replay", i)
	}
}

// eventTypes returns the types of the events waiting in the outbox, oldest first.
func eventTypes(t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()

	rows, err := pool.Query(context.Background(), "SELECT event_type FROM outbox ORDER BY created_at, id")
	require.NoError(t, err)

	types, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)

	return types
}

// The same request under the same Idempotency-Key, ten more times in a row and then twenty more
// at once: every repeat is answered with the first response, and the database is, row by row,
// what the first request left.
func TestAPI_DuplicatedRequestLeavesTheStateOfTheFirst(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	first := a.do(http.MethodPost, "/transfers", "key-1", validBody)
	require.Equal(t, http.StatusAccepted, first.Code)
	require.Empty(t, first.Header().Get(idempotency.ReplayedHeader), "The first answer is not a replay")

	once := testutil.Snapshot(t, a.pool)
	require.Len(t, once["transfers"], 1)
	require.Len(t, once["transfer_transitions"], 1, "The transfer was requested, and nothing else")
	require.Len(t, once["idempotency_keys"], 1)
	require.Empty(t, once["processed_messages"])
	require.Equal(t, []string{"TransferRequested"}, eventTypes(t, a.pool))

	assertReplaysOf(t, first, sendInOrder(a, "key-1", validBody, sequentialDuplicates))
	assert.Equal(t, once, testutil.Snapshot(t, a.pool), "Repeats in a row must not change anything")

	assertReplaysOf(t, first, sendAtOnce(a, "key-1", validBody, concurrentDuplicates))
	assert.Equal(t, once, testutil.Snapshot(t, a.pool), "Repeats at once must not change anything")
}

// Twenty requests with one key that nobody answered yet, all at once, in a database that already
// holds a transfer: one of them creates the transfer and the others get its response. What was
// there is untouched, exactly one row is added to each table, and from then on the key behaves
// like one that was answered once.
func TestAPI_RequestsRacingForAKeyLeaveTheStateOfOne(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	earlier := a.do(http.MethodPost, "/transfers", "key-1", validBody)
	require.Equal(t, http.StatusAccepted, earlier.Code)

	before := testutil.Snapshot(t, a.pool)

	racing := sendAtOnce(a, "key-2", anotherBody, concurrentDuplicates)

	var winners []*httptest.ResponseRecorder

	for i, response := range racing {
		assert.Equal(t, http.StatusAccepted, response.Code, "Request %d", i)
		assert.Equal(t, racing[0].Body.String(), response.Body.String(), "Request %d is about the same transfer", i)
		assert.Equal(t, racing[0].Header().Get("Location"), response.Header().Get("Location"), "Request %d", i)

		if response.Header().Get(idempotency.ReplayedHeader) == "" {
			winners = append(winners, response)
		}
	}

	require.Len(t, winners, 1, "One request creates the transfer, the others replay its response")
	assert.NotEqual(t, transferIDOf(t, earlier), transferIDOf(t, winners[0]), "Another key is another transfer")

	after := testutil.Snapshot(t, a.pool)

	for _, table := range []string{"transfers", "transfer_transitions", "outbox", "idempotency_keys"} {
		assert.Len(t, after[table], len(before[table])+1, "One row more in %s", table)
		assert.Subset(t, after[table], before[table], "The rows of the earlier transfer are untouched in %s", table)
	}

	assert.Equal(t, []string{"TransferRequested", "TransferRequested"}, eventTypes(t, a.pool), "One event for each transfer")
	assert.Empty(t, after["processed_messages"])

	assertReplaysOf(t, winners[0], sendInOrder(a, "key-2", anotherBody, sequentialDuplicates))
	assertReplaysOf(t, earlier, sendInOrder(a, "key-1", validBody, sequentialDuplicates))
	assert.Equal(t, after, testutil.Snapshot(t, a.pool), "Repeats of either key must not change anything")
}

// An Idempotency-Key that is sent again with another request is refused every time, in a row and
// at once, and neither the refusals nor the request that still matches the key change anything.
func TestAPI_DuplicatedKeyWithAnotherRequestChangesNothing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
	}{
		{name: "another amount", body: `{"from":"acc-source","to":"acc-destination","amount":1501,"currency":"BRL"}`},
		{name: "another source", body: `{"from":"acc-other","to":"acc-destination","amount":1500,"currency":"BRL"}`},
		{name: "another destination", body: `{"from":"acc-source","to":"acc-other","amount":1500,"currency":"BRL"}`},
		{name: "another currency", body: `{"from":"acc-source","to":"acc-destination","amount":1500,"currency":"USD"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			a := newAPI(t)

			first := a.do(http.MethodPost, "/transfers", "key-1", validBody)
			require.Equal(t, http.StatusAccepted, first.Code)

			once := testutil.Snapshot(t, a.pool)

			refused := sendInOrder(a, "key-1", tt.body, sequentialDuplicates)
			refused = append(refused, sendAtOnce(a, "key-1", tt.body, concurrentDuplicates)...)

			for i, response := range refused {
				assert.Equal(t, http.StatusConflict, response.Code, "Request %d", i)
				assert.Empty(t, response.Header().Get(idempotency.ReplayedHeader), "Request %d is not a replay", i)
				assert.Empty(t, response.Header().Get("Location"), "Request %d names no transfer", i)
			}

			assert.Equal(t, once, testutil.Snapshot(t, a.pool), "A refused request must not change anything")

			// The key still answers the request it was first used with
			assertReplaysOf(t, first, sendInOrder(a, "key-1", validBody, 1))
			assert.Equal(t, once, testutil.Snapshot(t, a.pool))
		})
	}
}

// The duplicates of two keys mixed together, all at once: each key keeps its own response, and the
// database is what the two first requests left.
func TestAPI_DuplicatesOfTwoKeysAtOnceKeepTheirOwnResponses(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	first := a.do(http.MethodPost, "/transfers", "key-1", validBody)
	require.Equal(t, http.StatusAccepted, first.Code)

	second := a.do(http.MethodPost, "/transfers", "key-2", anotherBody)
	require.Equal(t, http.StatusAccepted, second.Code)
	require.NotEqual(t, transferIDOf(t, first), transferIDOf(t, second))

	once := testutil.Snapshot(t, a.pool)

	var (
		wg                          sync.WaitGroup
		firstRepeats, secondRepeats []*httptest.ResponseRecorder
	)

	wg.Go(func() { firstRepeats = sendAtOnce(a, "key-1", validBody, concurrentDuplicates) })
	wg.Go(func() { secondRepeats = sendAtOnce(a, "key-2", anotherBody, concurrentDuplicates) })
	wg.Wait()

	assertReplaysOf(t, first, firstRepeats)
	assertReplaysOf(t, second, secondRepeats)

	assert.Equal(t, once, testutil.Snapshot(t, a.pool), "Repeats of two keys at once must not change anything")
}
