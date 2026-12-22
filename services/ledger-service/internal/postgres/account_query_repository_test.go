package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// accountQueryEnv is a ledgerEnv with the read side over the same database: the write side
// fills the books, as the saga does, and the queries read them back through the pool.
type accountQueryEnv struct {
	*ledgerEnv

	queries *postgres.AccountQueryRepository
}

// newAccountQueryEnv starts one database for a test. The cases that share it each have accounts of their own.
func newAccountQueryEnv(t *testing.T) *accountQueryEnv {
	t.Helper()

	env := newLedgerEnv(t)

	return &accountQueryEnv{ledgerEnv: env, queries: postgres.NewAccountQueryRepository(env.pool)}
}

// openPair opens a customer account and the system account its deposits come from.
func (e *accountQueryEnv) openPair(t *testing.T, name string) (customer, cash string) {
	t.Helper()

	customer, cash = "acc-"+name, "cash-"+name

	e.createAccount(t, customer, entity.AccountCustomer, "BRL")
	e.createAccount(t, cash, entity.AccountSystem, "BRL")

	return customer, cash
}

// deposit writes one entry outside a saga that credits the customer account, and so one line of its statement.
func (e *accountQueryEnv) deposit(t *testing.T, customer, cash string, amount int64) *entity.JournalEntry {
	t.Helper()

	return e.saveEntry(t, "", "",
		entity.DebitOf(cash, "BRL", amount),
		entity.CreditOf(customer, "BRL", amount))
}

// deposits writes n deposits of 1, 2, ... n, so the amount of a line says which deposit it is.
func (e *accountQueryEnv) deposits(t *testing.T, customer, cash string, n int) {
	t.Helper()

	for i := 1; i <= n; i++ {
		e.deposit(t, customer, cash, int64(i))
	}
}

func (e *accountQueryEnv) statement(t *testing.T, accountID string, before int64, limit int) []entity.StatementLine {
	t.Helper()

	lines, err := e.queries.FindStatement(context.Background(), accountID, before, limit)
	require.NoError(t, err)

	return lines
}

// amountsOf lists the amounts of the lines, in the order they came.
func amountsOf(lines []entity.StatementLine) []int64 {
	amounts := make([]int64, 0, len(lines))
	for _, line := range lines {
		amounts = append(amounts, line.Amount)
	}

	return amounts
}

func TestAccountQueryRepository_FindAccount(t *testing.T) {
	t.Parallel()

	env := newAccountQueryEnv(t)
	account := env.createAccount(t, "acc-known", entity.AccountCustomer, "BRL")

	tests := []struct {
		name string
		id   string
		want *entity.Account
	}{
		{"an account is read back as it was opened", "acc-known", account},
		{"an account that does not exist is nil", "acc-nobody", nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			found, err := env.queries.FindAccount(context.Background(), tt.id)

			require.NoError(t, err)
			assert.Equal(t, tt.want, found)
		})
	}
}

func TestAccountQueryRepository_FindBalance(t *testing.T) {
	t.Parallel()

	env := newAccountQueryEnv(t)

	customer, cash := env.openPair(t, "balance")
	env.createAccount(t, "acc-quiet", entity.AccountCustomer, "USD")

	// 10000 in, then 1500 out through a step of a saga
	env.deposit(t, customer, cash, 10_000)
	env.saveEntry(t, uuid.NewString(), entity.StepDebit,
		entity.DebitOf(customer, "BRL", 1500),
		entity.CreditOf(cash, "BRL", 1500))

	tests := []struct {
		name string
		id   string
		want *entity.AccountBalance
	}{
		{
			name: "the balance is the credits minus the debits",
			id:   customer,
			want: &entity.AccountBalance{AccountID: customer, Currency: "BRL", Balance: 8500},
		},
		{
			name: "a system account may be negative",
			id:   cash,
			want: &entity.AccountBalance{AccountID: cash, Currency: "BRL", Balance: -8500},
		},
		{
			name: "an account with no postings has a balance of zero, in its currency",
			id:   "acc-quiet",
			want: &entity.AccountBalance{AccountID: "acc-quiet", Currency: "USD", Balance: 0},
		},
		{
			name: "an account that does not exist has no balance, not a balance of zero",
			id:   "acc-nobody",
			want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			balance, err := env.queries.FindBalance(context.Background(), tt.id)

			require.NoError(t, err)
			assert.Equal(t, tt.want, balance)
		})
	}
}

// Each line is the side of an entry that touched the account, with what the entry says, and
// the lines come newest first.
func TestAccountQueryRepository_FindStatement_LinesCarryTheirEntryNewestFirst(t *testing.T) {
	t.Parallel()

	env := newAccountQueryEnv(t)
	customer, cash := env.openPair(t, "lines")

	saga := uuid.NewString()

	deposit := env.deposit(t, customer, cash, 10_000)
	debit := env.saveEntry(t, saga, entity.StepDebit,
		entity.DebitOf(customer, "BRL", 1500),
		entity.CreditOf(cash, "BRL", 1500))
	reversal, err := debit.Reversal(noon.Add(time.Minute))
	require.NoError(t, err)
	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		require.NoError(t, env.repo.SaveEntry(ctx, tx, reversal))
	})

	lines := env.statement(t, customer, 0, 10)
	require.Len(t, lines, 3)

	// The posting ids are whatever the sequence gave; what matters is that they only go down
	assert.Greater(t, lines[0].PostingID, lines[1].PostingID)
	assert.Greater(t, lines[1].PostingID, lines[2].PostingID)

	for i := range lines {
		lines[i].PostingID = 0
	}

	assert.Equal(t, []entity.StatementLine{
		{
			EntryID: reversal.ID, Side: entity.Credit, Amount: 1500, Currency: "BRL",
			Description: "reversal of entry " + debit.ID, SagaID: saga, Step: entity.StepReversal,
			CreatedAt: noon.Add(time.Minute),
		},
		{
			EntryID: debit.ID, Side: entity.Debit, Amount: 1500, Currency: "BRL",
			Description: "a movement", SagaID: saga, Step: entity.StepDebit,
			CreatedAt: noon,
		},
		{
			EntryID: deposit.ID, Side: entity.Credit, Amount: 10_000, Currency: "BRL",
			Description: "a movement",
			CreatedAt:   noon,
		},
	}, lines)

	for _, line := range lines {
		assert.Equal(t, time.UTC, line.CreatedAt.Location())
	}
}

func TestAccountQueryRepository_FindStatement_PageBoundaries(t *testing.T) {
	t.Parallel()

	env := newAccountQueryEnv(t)

	tests := []struct {
		name     string
		account  string // the name of the pair of accounts of the case
		postings int
		limit    int
		want     []int64 // the amounts expected, which name the deposits
	}{
		{name: "fewer postings than the limit", account: "fewer", postings: 2, limit: 3, want: []int64{2, 1}},
		{name: "exactly the limit", account: "exact", postings: 3, limit: 3, want: []int64{3, 2, 1}},
		{name: "one posting more than the limit", account: "more", postings: 4, limit: 3, want: []int64{4, 3, 2}},
		{name: "a limit of one", account: "one", postings: 3, limit: 1, want: []int64{3}},
		{name: "an account with no postings", account: "empty", postings: 0, limit: 3, want: []int64{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			customer, cash := env.openPair(t, tt.account)
			env.deposits(t, customer, cash, tt.postings)

			lines := env.statement(t, customer, 0, tt.limit)

			assert.Equal(t, tt.want, amountsOf(lines))
		})
	}

	t.Run("an account that does not exist has no lines", func(t *testing.T) {
		t.Parallel()

		assert.Empty(t, env.statement(t, "acc-nobody", 0, 3))
	})
}

// Walking the statement page by page, each one starting below the last posting of the page
// before, reads every posting once: none twice, none skipped.
func TestAccountQueryRepository_FindStatement_CursorContinuity(t *testing.T) {
	t.Parallel()

	env := newAccountQueryEnv(t)

	tests := []struct {
		name      string
		account   string
		postings  int
		limit     int
		wantPages []int // how many lines each page has, until the empty one
	}{
		{name: "the last page is partial", account: "partial", postings: 7, limit: 3, wantPages: []int{3, 3, 1}},
		{name: "the last page is full", account: "full", postings: 6, limit: 3, wantPages: []int{3, 3}},
		{name: "one posting per page", account: "single", postings: 4, limit: 1, wantPages: []int{1, 1, 1, 1}},
		{name: "everything fits the first page", account: "fits", postings: 2, limit: 5, wantPages: []int{2}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			customer, cash := env.openPair(t, tt.account)
			env.deposits(t, customer, cash, tt.postings)

			var (
				walked []entity.StatementLine
				pages  []int
				before int64
			)

			for {
				page := env.statement(t, customer, before, tt.limit)
				if len(page) == 0 {
					break
				}

				pages = append(pages, len(page))
				walked = append(walked, page...)
				before = page[len(page)-1].PostingID

				require.LessOrEqual(t, len(pages), tt.postings, "The walk must end")
			}

			assert.Equal(t, tt.wantPages, pages)

			// Newest first, down to the first deposit: no line twice, no line skipped
			want := make([]int64, 0, tt.postings)
			for amount := int64(tt.postings); amount >= 1; amount-- {
				want = append(want, amount)
			}

			assert.Equal(t, want, amountsOf(walked))

			// The pages put together are the statement read in one go
			assert.Equal(t, env.statement(t, customer, 0, tt.postings+1), walked)
		})
	}
}

// A posting written while the client is between two pages is newer than the cursor, so the
// next page neither repeats a line nor skips one. An offset would do both.
func TestAccountQueryRepository_FindStatement_NewPostingsDoNotShiftThePages(t *testing.T) {
	t.Parallel()

	env := newAccountQueryEnv(t)
	customer, cash := env.openPair(t, "moving")

	env.deposits(t, customer, cash, 5)

	first := env.statement(t, customer, 0, 2)
	require.Equal(t, []int64{5, 4}, amountsOf(first))

	env.deposit(t, customer, cash, 600)
	env.deposit(t, customer, cash, 700)

	second := env.statement(t, customer, first[1].PostingID, 2)
	assert.Equal(t, []int64{3, 2}, amountsOf(second))

	// Read again from the top, the new postings come first
	assert.Equal(t, []int64{700, 600}, amountsOf(env.statement(t, customer, 0, 2)))
}

func TestAccountQueryRepository_FindStatement_IsolationBetweenAccounts(t *testing.T) {
	t.Parallel()

	env := newAccountQueryEnv(t)

	env.createAccount(t, "acc-iso-a", entity.AccountCustomer, "BRL")
	env.createAccount(t, "acc-iso-b", entity.AccountCustomer, "BRL")
	env.createAccount(t, "cash-iso", entity.AccountSystem, "BRL")

	// The postings of the two accounts are interleaved in the table
	env.deposit(t, "acc-iso-a", "cash-iso", 101)
	env.deposit(t, "acc-iso-b", "cash-iso", 201)
	env.deposit(t, "acc-iso-a", "cash-iso", 102)
	env.deposit(t, "acc-iso-b", "cash-iso", 202)
	env.deposit(t, "acc-iso-a", "cash-iso", 103)

	tests := []struct {
		name    string
		account string
		limit   int
		want    [][]int64 // the amounts of each page
	}{
		{name: "the first account sees its own postings only", account: "acc-iso-a", limit: 2, want: [][]int64{{103, 102}, {101}}},
		{name: "the second account sees its own postings only", account: "acc-iso-b", limit: 1, want: [][]int64{{202}, {201}}},
		{name: "the other side of every entry sees them all", account: "cash-iso", limit: 3, want: [][]int64{{103, 202, 102}, {201, 101}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var before int64

			for i, want := range tt.want {
				page := env.statement(t, tt.account, before, tt.limit)

				require.Equal(t, want, amountsOf(page), "page %d", i+1)

				before = page[len(page)-1].PostingID
			}

			assert.Empty(t, env.statement(t, tt.account, before, tt.limit), "Nothing is left after the last page")
		})
	}

	t.Run("a cursor taken from one account shows another account nothing that is not its own", func(t *testing.T) {
		t.Parallel()

		newestOfA := env.statement(t, "acc-iso-a", 0, 1)[0].PostingID

		assert.Equal(t, []int64{202, 201}, amountsOf(env.statement(t, "acc-iso-b", newestOfA, 10)))
	})
}
