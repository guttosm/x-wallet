package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
	"github.com/guttosm/x-wallet/services/ledger-service/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noon is the moment the accounts of these tests are opened and their entries written.
var noon = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

// api is the account API wired as the service wires it, over a real database: the handler, the
// query service and the query repository. The books are filled through the repository of the saga.
// The cases that share one each have accounts of their own.
type api struct {
	pool   *pgxpool.Pool
	ledger *postgres.LedgerRepository
	router *gin.Engine
}

func newAPI(t *testing.T) *api {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	accounts := service.NewAccountQueryService(postgres.NewAccountQueryRepository(pool))

	return &api{
		pool:   pool,
		ledger: postgres.NewLedgerRepository(),
		router: httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(accounts)),
	}
}

// openAccount opens an account in a transaction of its own.
func (a *api) openAccount(t *testing.T, id string, accountType entity.AccountType, currency string) {
	t.Helper()

	account, err := entity.NewAccount(id, accountType, currency, noon)
	require.NoError(t, err)

	ctx := context.Background()

	tx, err := a.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	require.NoError(t, a.ledger.CreateAccount(ctx, tx, account))
	require.NoError(t, tx.Commit(ctx))
}

// post writes a balanced entry in a transaction of its own.
func (a *api) post(t *testing.T, sagaID, step, description string, postings ...entity.Posting) *entity.JournalEntry {
	t.Helper()

	entry, err := entity.NewJournalEntry(sagaID, step, description, postings, noon)
	require.NoError(t, err)

	ctx := context.Background()

	tx, err := a.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	require.NoError(t, a.ledger.SaveEntry(ctx, tx, entry))
	require.NoError(t, tx.Commit(ctx))

	return entry
}

// openPair opens a customer account and the system account its deposits come from.
func (a *api) openPair(t *testing.T, name string) (customer, cash string) {
	t.Helper()

	customer, cash = "acc-"+name, "cash-"+name

	a.openAccount(t, customer, entity.AccountCustomer, "BRL")
	a.openAccount(t, cash, entity.AccountSystem, "BRL")

	return customer, cash
}

// deposits writes n deposits of 1, 2, ... n, so the amount of an item says which deposit it is.
func (a *api) deposits(t *testing.T, customer, cash string, n int) {
	t.Helper()

	for i := 1; i <= n; i++ {
		a.post(t, "", "", "deposit "+strconv.Itoa(i),
			entity.DebitOf(cash, "BRL", int64(i)),
			entity.CreditOf(customer, "BRL", int64(i)))
	}
}

func (a *api) get(target string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	a.router.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, target, nil))

	return recorder
}

// statementItem is one posting, as a client reads it.
type statementItem struct {
	EntryID     string    `json:"entry_id"`
	Side        string    `json:"side"`
	Amount      int64     `json:"amount"`
	Currency    string    `json:"currency"`
	Description string    `json:"description"`
	SagaID      string    `json:"saga_id"`
	Step        string    `json:"step"`
	CreatedAt   time.Time `json:"created_at"`
}

// statementPage is one page of the statement, as a client reads it.
type statementPage struct {
	Items      []statementItem `json:"items"`
	NextCursor string          `json:"next_cursor"`
}

// statement reads one page as a client does: the cursor is sent back exactly as it was received.
func (a *api) statement(t *testing.T, accountID string, limit int, cursor string) statementPage {
	t.Helper()

	query := url.Values{}
	if limit != 0 {
		query.Set("limit", strconv.Itoa(limit))
	}

	if cursor != "" {
		query.Set("cursor", cursor)
	}

	recorder := a.get("/accounts/" + accountID + "/statement?" + query.Encode())
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

	var page statementPage
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &page))
	require.NotNil(t, page.Items, "The items are a list, even when empty")

	return page
}

func TestAPI_Balance(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	customer, cash := a.openPair(t, "balance")
	a.openAccount(t, "acc-quiet", entity.AccountCustomer, "USD")

	// 10000 in, then 1500 out through a step of a saga
	a.post(t, "", "", "deposit",
		entity.DebitOf(cash, "BRL", 10_000),
		entity.CreditOf(customer, "BRL", 10_000))
	a.post(t, uuid.NewString(), entity.StepDebit, "debit of a transfer",
		entity.DebitOf(customer, "BRL", 1500),
		entity.CreditOf(cash, "BRL", 1500))

	tests := []struct {
		name string
		id   string
		want string
	}{
		{name: "the balance is derived from the postings", id: customer, want: `{"account_id":"acc-balance","currency":"BRL","balance":8500}`},
		{name: "a system account may be negative", id: cash, want: `{"account_id":"cash-balance","currency":"BRL","balance":-8500}`},
		{name: "an account with no postings holds zero", id: "acc-quiet", want: `{"account_id":"acc-quiet","currency":"USD","balance":0}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := a.get("/accounts/" + tt.id + "/balance")

			require.Equal(t, http.StatusOK, recorder.Code)
			assert.JSONEq(t, tt.want, recorder.Body.String())
		})
	}
}

func TestAPI_UnknownAccount(t *testing.T) {
	t.Parallel()

	a := newAPI(t)
	a.openAccount(t, "acc-known", entity.AccountCustomer, "BRL")

	tests := []struct {
		name   string
		target string
	}{
		{name: "balance", target: "/accounts/acc-nobody/balance"},
		{name: "statement", target: "/accounts/acc-nobody/statement"},
		{name: "statement with a limit", target: "/accounts/acc-nobody/statement?limit=5"},
		{name: "statement with a cursor", target: "/accounts/acc-nobody/statement?cursor=" + httpapi.EncodeCursor(1)},
		{name: "balance of an id longer than any account", target: "/accounts/" + strings.Repeat("a", 65) + "/balance"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := a.get(tt.target)

			assert.Equal(t, http.StatusNotFound, recorder.Code)
			assert.Equal(t, "Account not found", errorMessage(t, recorder))
		})
	}
}

func TestAPI_Statement_InvalidQueryOfAKnownAccount(t *testing.T) {
	t.Parallel()

	a := newAPI(t)
	a.openAccount(t, "acc-known", entity.AccountCustomer, "BRL")

	tests := []struct {
		name  string
		query string
	}{
		{name: "limit of zero", query: "?limit=0"},
		{name: "limit above the maximum", query: "?limit=101"},
		{name: "limit that is not a number", query: "?limit=ten"},
		{name: "cursor that does not decode", query: "?cursor=***"},
		{name: "cursor that is a bare posting id", query: "?cursor=42"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := a.get("/accounts/acc-known/statement" + tt.query)

			assert.Equal(t, http.StatusBadRequest, recorder.Code)
			assert.True(t, strings.HasPrefix(errorMessage(t, recorder), "Invalid request: "))
		})
	}
}

func TestAPI_Statement_AccountWithNoPostings(t *testing.T) {
	t.Parallel()

	a := newAPI(t)
	a.openAccount(t, "acc-quiet", entity.AccountCustomer, "BRL")

	recorder := a.get("/accounts/acc-quiet/statement")

	require.Equal(t, http.StatusOK, recorder.Code)
	assert.JSONEq(t, `{"items": []}`, recorder.Body.String())
}

// The statement of the source of a transfer that was debited and then reversed, after a deposit:
// each item is the side of the entry that touched the account, newest first.
func TestAPI_Statement_Items(t *testing.T) {
	t.Parallel()

	a := newAPI(t)
	customer, cash := a.openPair(t, "items")
	a.openAccount(t, "transit:BRL", entity.AccountSystem, "BRL")

	saga := uuid.NewString()

	deposit := a.post(t, "", "", "seed deposit",
		entity.DebitOf(cash, "BRL", 10_000),
		entity.CreditOf(customer, "BRL", 10_000))
	debit := a.post(t, saga, entity.StepDebit, "debit of transfer "+saga,
		entity.DebitOf(customer, "BRL", 1500),
		entity.CreditOf("transit:BRL", "BRL", 1500))
	reversal := a.post(t, saga, entity.StepReversal, "reversal of entry "+debit.ID,
		entity.DebitOf("transit:BRL", "BRL", 1500),
		entity.CreditOf(customer, "BRL", 1500))

	recorder := a.get("/accounts/" + customer + "/statement")

	require.Equal(t, http.StatusOK, recorder.Code)
	assert.JSONEq(t, `{
		"items": [
			{
				"entry_id": "`+reversal.ID+`", "side": "CREDIT", "amount": 1500, "currency": "BRL",
				"description": "reversal of entry `+debit.ID+`", "saga_id": "`+saga+`", "step": "REVERSAL",
				"created_at": "2026-12-04T12:00:00Z"
			},
			{
				"entry_id": "`+debit.ID+`", "side": "DEBIT", "amount": 1500, "currency": "BRL",
				"description": "debit of transfer `+saga+`", "saga_id": "`+saga+`", "step": "DEBIT",
				"created_at": "2026-12-04T12:00:00Z"
			},
			{
				"entry_id": "`+deposit.ID+`", "side": "CREDIT", "amount": 10000, "currency": "BRL",
				"description": "seed deposit",
				"created_at": "2026-12-04T12:00:00Z"
			}
		]
	}`, recorder.Body.String())

	// The transit account has a colon in its id, and reads the other side of the same entries
	transit := a.statement(t, "transit:BRL", 0, "")
	require.Len(t, transit.Items, 2)
	assert.Equal(t, "DEBIT", transit.Items[0].Side)
	assert.Equal(t, "CREDIT", transit.Items[1].Side)
}

// A client follows next_cursor until there is none, and reads every posting once.
func TestAPI_Statement_WalkThroughThePages(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	tests := []struct {
		name      string
		account   string
		postings  int
		limit     int   // zero leaves the limit out of the request
		wantPages []int // how many items each page has
	}{
		{name: "the last page is partial", account: "partial", postings: 7, limit: 3, wantPages: []int{3, 3, 1}},
		{name: "the last page is full, and no empty page follows it", account: "full", postings: 6, limit: 3, wantPages: []int{3, 3}},
		{name: "one item per page", account: "single", postings: 3, limit: 1, wantPages: []int{1, 1, 1}},
		{name: "exactly one page", account: "exact", postings: 4, limit: 4, wantPages: []int{4}},
		{name: "the default limit is 20", account: "default", postings: 45, limit: 0, wantPages: []int{20, 20, 5}},
		{name: "the largest limit", account: "largest", postings: 101, limit: 100, wantPages: []int{100, 1}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			customer, cash := a.openPair(t, tt.account)
			a.deposits(t, customer, cash, tt.postings)

			var (
				pages   []int
				amounts []int64
				cursor  string
			)

			for {
				page := a.statement(t, customer, tt.limit, cursor)

				pages = append(pages, len(page.Items))
				for _, item := range page.Items {
					amounts = append(amounts, item.Amount)
				}

				if page.NextCursor == "" {
					break
				}

				require.NotEqual(t, cursor, page.NextCursor, "The cursor moves on every page")
				cursor = page.NextCursor

				require.LessOrEqual(t, len(pages), tt.postings, "The walk must end")
			}

			assert.Equal(t, tt.wantPages, pages)

			// Newest first, down to the first deposit: no item twice, no item skipped
			want := make([]int64, 0, tt.postings)
			for amount := int64(tt.postings); amount >= 1; amount-- {
				want = append(want, amount)
			}

			assert.Equal(t, want, amounts)
		})
	}
}

// Two accounts whose postings are interleaved, and that share the other side of every entry:
// the pages of one never show a posting of the other.
func TestAPI_Statement_AccountsDoNotMix(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	a.openAccount(t, "acc-mix-a", entity.AccountCustomer, "BRL")
	a.openAccount(t, "acc-mix-b", entity.AccountCustomer, "BRL")
	a.openAccount(t, "cash-mix", entity.AccountSystem, "BRL")

	for i := int64(1); i <= 3; i++ {
		a.post(t, "", "", "deposit to a", entity.DebitOf("cash-mix", "BRL", 100+i), entity.CreditOf("acc-mix-a", "BRL", 100+i))
		a.post(t, "", "", "deposit to b", entity.DebitOf("cash-mix", "BRL", 200+i), entity.CreditOf("acc-mix-b", "BRL", 200+i))
	}

	tests := []struct {
		name    string
		account string
		want    [][]int64 // the amounts of each page, two items a page
	}{
		{name: "the first account", account: "acc-mix-a", want: [][]int64{{103, 102}, {101}}},
		{name: "the second account", account: "acc-mix-b", want: [][]int64{{203, 202}, {201}}},
		{name: "the account on the other side of them all", account: "cash-mix", want: [][]int64{{203, 103}, {202, 102}, {201, 101}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cursor := ""

			for i, want := range tt.want {
				page := a.statement(t, tt.account, 2, cursor)

				got := make([]int64, 0, len(page.Items))
				for _, item := range page.Items {
					got = append(got, item.Amount)
				}

				require.Equal(t, want, got, "page %d", i+1)

				cursor = page.NextCursor
			}

			assert.Empty(t, cursor, "The last page has no next_cursor")
		})
	}
}
