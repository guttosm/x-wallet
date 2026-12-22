package postgres_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeBalanced saves an entry and opens the accounts it posts to that do not exist yet.
func (e *ledgerEnv) writeBalanced(t *testing.T, entry *entity.JournalEntry) *entity.JournalEntry {
	t.Helper()

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		for _, posting := range entry.Postings {
			kind := entity.AccountCustomer
			if posting.AccountID == entity.TransitAccountID(posting.Currency) || posting.AccountID == "cash:"+posting.Currency {
				kind = entity.AccountSystem
			}

			account, err := entity.NewAccount(posting.AccountID, kind, posting.Currency, noon)
			require.NoError(t, err)
			_, err = e.repo.EnsureAccount(ctx, tx, account)
			require.NoError(t, err)
		}

		require.NoError(t, e.repo.SaveEntry(ctx, tx, entry))
	})

	return entry
}

// fund puts money into a customer account from the cash account of its currency.
func (e *ledgerEnv) fund(t *testing.T, accountID string, amount int64, currency string) {
	t.Helper()

	entry, err := entity.NewJournalEntry("", "", "a deposit", []entity.Posting{
		entity.DebitOf("cash:"+currency, currency, amount),
		entity.CreditOf(accountID, currency, amount),
	}, noon)
	require.NoError(t, err)

	e.writeBalanced(t, entry)
}

// debitAt writes the DEBIT step of a new saga at the given moment and returns the saga.
func (e *ledgerEnv) debitAt(t *testing.T, sagaID, source string, amount int64, currency string, at time.Time) *entity.Transfer {
	t.Helper()

	transfer, _ := e.debitEntryAt(t, sagaID, source, amount, currency, at)

	return transfer
}

// debitEntryAt is debitAt for the tests that go on to credit or reverse the saga.
func (e *ledgerEnv) debitEntryAt(t *testing.T, sagaID, source string, amount int64, currency string, at time.Time) (*entity.Transfer, *entity.JournalEntry) {
	t.Helper()

	transfer, err := entity.NewTransfer(sagaID, source, "dest-"+currency, amount, currency, at)
	require.NoError(t, err)

	entry, err := transfer.DebitEntry(at)
	require.NoError(t, err)

	return transfer, e.writeBalanced(t, entry)
}

// readBooks reads the books as the reconciliation does.
func (e *ledgerEnv) readBooks(t *testing.T, stuckBefore time.Time) []entity.CurrencyBooks {
	t.Helper()

	books, err := postgres.NewReconciliationRepository(e.pool).ReadBooks(context.Background(), stuckBefore)
	require.NoError(t, err)

	return books
}

func TestReconciliationRepository_ReadBooks_NoPostings(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	env.createAccount(t, "acc-a", entity.AccountCustomer, "BRL")

	assert.Empty(t, env.readBooks(t, noon))
}

func TestReconciliationRepository_ReadBooks_EachCurrencyHasBooksOfItsOwn(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	// USD is written first: the books come ordered by currency, not by age
	env.fund(t, "usd-a", 900, "USD")

	// EUR: one saga in flight
	env.fund(t, "eur-a", 5_000, "EUR")
	env.debitAt(t, uuid.NewString(), "eur-a", 320, "EUR", noon)

	// BRL: two sagas in flight, one credited and one reversed
	env.fund(t, "brl-a", 10_000, "BRL")
	env.debitAt(t, uuid.NewString(), "brl-a", 1500, "BRL", noon)
	env.debitAt(t, uuid.NewString(), "brl-a", 250, "BRL", noon)

	credited, _ := env.debitEntryAt(t, uuid.NewString(), "brl-a", 700, "BRL", noon)
	creditEntry, err := credited.CreditEntry(noon)
	require.NoError(t, err)
	env.writeBalanced(t, creditEntry)

	_, debitEntry := env.debitEntryAt(t, uuid.NewString(), "brl-a", 40, "BRL", noon)
	reversalEntry, err := debitEntry.Reversal(noon)
	require.NoError(t, err)
	env.writeBalanced(t, reversalEntry)

	assert.Equal(t, []entity.CurrencyBooks{
		{Currency: "BRL", TransitBalance: 1750, InFlightAmount: 1750, InFlightSagas: 2},
		{Currency: "EUR", TransitBalance: 320, InFlightAmount: 320, InFlightSagas: 1},
		{Currency: "USD"},
	}, env.readBooks(t, noon))
}

func TestReconciliationRepository_ReadBooks_StuckBoundary(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	env.fund(t, "acc-a", 10_000, "BRL")
	saga := env.debitAt(t, uuid.NewString(), "acc-a", 1500, "BRL", noon)

	inFlight := entity.CurrencyBooks{Currency: "BRL", TransitBalance: 1500, InFlightAmount: 1500, InFlightSagas: 1}

	stuck := inFlight
	stuck.StuckAmount = 1500
	stuck.StuckSagas = 1
	stuck.StuckSagaIDs = []string{saga.ID}
	stuck.OldestStuckAt = noon

	tests := []struct {
		name        string
		stuckBefore time.Time
		want        entity.CurrencyBooks
	}{
		{"a saga debited after the moment is in flight", noon.Add(-time.Minute), inFlight},
		{"a saga debited at the very moment is in flight", noon, inFlight},
		{"a saga debited a microsecond before the moment is stuck", noon.Add(time.Microsecond), stuck},
		{"a saga debited long before the moment is stuck", noon.Add(24 * time.Hour), stuck},
		{"the zero time counts no saga as stuck", time.Time{}, inFlight},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, []entity.CurrencyBooks{tt.want}, env.readBooks(t, tt.stuckBefore))
		})
	}
}

func TestReconciliationRepository_ReadBooks_NamesTheOldestStuckSagas(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	env.fund(t, "acc-a", 10_000, "BRL")

	// Written newest first, so the order of the sample is not the order of insertion
	total := entity.StuckSagaSample + 2
	ids := make([]string, total)

	for i := total - 1; i >= 0; i-- {
		ids[i] = env.debitAt(t, uuid.NewString(), "acc-a", 100, "BRL", noon.Add(time.Duration(i)*time.Second)).ID
	}

	// Two sagas debited at the same moment are told apart by their ids
	twins := []string{
		env.debitAt(t, uuid.NewString(), "acc-a", 1, "BRL", noon.Add(-time.Hour)).ID,
		env.debitAt(t, uuid.NewString(), "acc-a", 1, "BRL", noon.Add(-time.Hour)).ID,
	}
	slices.Sort(twins)

	// In flight, and not stuck
	env.debitAt(t, uuid.NewString(), "acc-a", 5, "BRL", noon.Add(time.Hour))

	books := env.readBooks(t, noon.Add(time.Minute))

	require.Len(t, books, 1)
	assert.EqualValues(t, total+3, books[0].InFlightSagas)
	assert.EqualValues(t, 100*total+7, books[0].InFlightAmount)
	assert.EqualValues(t, total+2, books[0].StuckSagas, "Every stuck saga is counted")
	assert.EqualValues(t, 100*total+2, books[0].StuckAmount)
	assert.Equal(t, noon.Add(-time.Hour), books[0].OldestStuckAt)
	assert.Equal(t, append(twins, ids[:entity.StuckSagaSample-2]...), books[0].StuckSagaIDs, "Only the oldest are named")
}

// TestReconciliationRepository_ReadBooks_LaterPassesAgreeWithARecount reads the books again and again
// with one repository, which only reads what is new, and compares each pass with a repository that
// has never read anything, which adds up the whole ledger.
func TestReconciliationRepository_ReadBooks_LaterPassesAgreeWithARecount(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	repo := postgres.NewReconciliationRepository(env.pool)

	check := func(pass string) {
		t.Helper()

		books, err := repo.ReadBooks(context.Background(), noon.Add(time.Minute))
		require.NoError(t, err)
		assert.Equal(t, env.readBooks(t, noon.Add(time.Minute)), books, pass)
	}

	check("no postings")

	env.fund(t, "acc-a", 10_000, "BRL")
	early, earlyDebit := env.debitEntryAt(t, uuid.NewString(), "acc-a", 1500, "BRL", noon)
	late, _ := env.debitEntryAt(t, uuid.NewString(), "acc-a", 250, "BRL", noon)

	// The second pass settles what the first one read, and the third starts from there
	for range 3 {
		check("two sagas in flight")
	}

	credit, err := late.CreditEntry(noon)
	require.NoError(t, err)
	env.writeBalanced(t, credit)
	check("one was credited after it was settled")

	env.fund(t, "usd-a", 900, "USD")
	env.debitAt(t, uuid.NewString(), "usd-a", 40, "USD", noon)
	check("a new currency")
	check("a new currency, settled")

	reversal, err := earlyDebit.Reversal(noon)
	require.NoError(t, err)
	env.writeBalanced(t, reversal)
	check("the oldest saga was reversed: " + early.ID)
	check("the oldest saga was reversed, settled")
}

// TestReconciliationRepository_ReadBooks_PostingsThatCommitLate covers the reason a pass does not
// trust the highest posting it can see: a transaction that is still running may hold a lower one.
func TestReconciliationRepository_ReadBooks_PostingsThatCommitLate(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	repo := postgres.NewReconciliationRepository(env.pool)
	ctx := context.Background()

	env.fund(t, "acc-a", 10_000, "BRL")
	env.fund(t, "acc-b", 10_000, "BRL")

	transfer, err := entity.NewTransfer(uuid.NewString(), "acc-a", "acc-c", 700, "BRL", noon)
	require.NoError(t, err)

	entry, err := transfer.DebitEntry(noon)
	require.NoError(t, err)

	// The transit account exists before, so the slow transaction makes nobody wait
	env.createAccount(t, entity.TransitAccountID("BRL"), entity.AccountSystem, "BRL")

	slow, err := env.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = slow.Rollback(ctx) }()

	require.NoError(t, env.repo.SaveEntry(ctx, slow, entry))

	// Written after the slow one and committed before it
	env.debitAt(t, uuid.NewString(), "acc-b", 40, "BRL", noon)

	for range 3 {
		books, err := repo.ReadBooks(ctx, noon)
		require.NoError(t, err)
		assert.Equal(t, []entity.CurrencyBooks{
			{Currency: "BRL", TransitBalance: 40, InFlightAmount: 40, InFlightSagas: 1},
		}, books)
	}

	require.NoError(t, slow.Commit(ctx))

	for range 3 {
		books, err := repo.ReadBooks(ctx, noon)
		require.NoError(t, err)
		assert.Equal(t, []entity.CurrencyBooks{
			{Currency: "BRL", TransitBalance: 740, InFlightAmount: 740, InFlightSagas: 2},
		}, books, "The postings that appeared late are counted")
	}
}

func TestReconciliationRepository_ReadBooks_CachedBalanceDrift(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	repo := postgres.NewReconciliationRepository(env.pool)
	ctx := context.Background()

	env.fund(t, "acc-a", 10_000, "BRL")
	env.fund(t, "acc-b", 5_000, "BRL")
	env.fund(t, "acc-c", 1_000, "BRL")

	// One too high and one too low: the errors must not cancel out
	_, err := env.pool.Exec(ctx, "UPDATE accounts SET balance = balance + CASE id WHEN 'acc-a' THEN 30 ELSE -30 END WHERE id IN ('acc-a', 'acc-b')")
	require.NoError(t, err)

	for range 2 {
		books, err := repo.ReadBooks(ctx, noon)
		require.NoError(t, err)
		assert.Equal(t, []entity.CurrencyBooks{
			{Currency: "BRL", CachedBalanceDrift: 60, DriftedAccounts: 2},
		}, books, "It is reported for as long as it lasts")
	}

	_, err = env.pool.Exec(ctx, "UPDATE accounts SET balance = balance - CASE id WHEN 'acc-a' THEN 30 ELSE -30 END WHERE id IN ('acc-a', 'acc-b')")
	require.NoError(t, err)

	books, err := repo.ReadBooks(ctx, noon)
	require.NoError(t, err)
	assert.Equal(t, []entity.CurrencyBooks{{Currency: "BRL"}}, books, "And no longer")
}

func TestReconciliationRepository_ReadBooks_CancelledContext(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	books, err := postgres.NewReconciliationRepository(env.pool).ReadBooks(ctx, noon)

	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, books)
}
