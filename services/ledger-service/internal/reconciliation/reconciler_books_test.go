package reconciliation_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/reconciliation"
	"github.com/guttosm/x-wallet/services/ledger-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// booksEnv is a ledger of its own and the reconciler that checks it, wired as the application
// does. Reconciliation is about the whole ledger, so every case has a database to itself.
type booksEnv struct {
	pool       *pgxpool.Pool
	ledger     *postgres.LedgerRepository
	alerter    *recordingAlerter
	reconciler *reconciliation.Reconciler
}

func newBooksEnv(t *testing.T) *booksEnv {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	alerter := &recordingAlerter{}

	return &booksEnv{
		pool:       pool,
		ledger:     postgres.NewLedgerRepository(),
		alerter:    alerter,
		reconciler: reconciliation.NewReconciler(postgres.NewReconciliationRepository(pool), alerter, never, grace),
	}
}

// justNow is a moment within the grace period, as PostgreSQL stores it.
func justNow() time.Time {
	return time.Now().UTC().Truncate(time.Microsecond)
}

// longAgo is a moment before the grace period, each call a little later than the one before.
func longAgo(order int) time.Time {
	return justNow().Add(-2 * grace).Add(time.Duration(order) * time.Second)
}

// inTx runs fn in a transaction and commits it.
func (e *booksEnv) inTx(t *testing.T, fn func(ctx context.Context, tx pgx.Tx)) {
	t.Helper()

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	fn(ctx, tx)

	require.NoError(t, tx.Commit(ctx))
}

// write saves a balanced entry, opening the accounts it posts to that do not exist yet: the
// transit and cash accounts as system accounts, any other as a customer account.
func (e *booksEnv) write(t *testing.T, entry *entity.JournalEntry) *entity.JournalEntry {
	t.Helper()

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		for _, posting := range entry.Postings {
			kind := entity.AccountCustomer
			if posting.AccountID == entity.TransitAccountID(posting.Currency) || posting.AccountID == cashAccount(posting.Currency) {
				kind = entity.AccountSystem
			}

			account, err := entity.NewAccount(posting.AccountID, kind, posting.Currency, entry.CreatedAt)
			require.NoError(t, err)
			_, err = e.ledger.EnsureAccount(ctx, tx, account)
			require.NoError(t, err)
		}

		require.NoError(t, e.ledger.SaveEntry(ctx, tx, entry))
	})

	return entry
}

// cashAccount is the system account the deposits of these tests come from.
func cashAccount(currency string) string {
	return "cash:" + currency
}

// deposit puts money into a customer account with an entry outside any saga.
func (e *booksEnv) deposit(t *testing.T, accountID string, amount int64, currency string) {
	t.Helper()

	entry, err := entity.NewJournalEntry("", "", "a deposit for the test", []entity.Posting{
		entity.DebitOf(cashAccount(currency), currency, amount),
		entity.CreditOf(accountID, currency, amount),
	}, justNow())
	require.NoError(t, err)

	e.write(t, entry)
}

// transferInFlight is a saga the tests carry step by step, with the entries the service writes.
type transferInFlight struct {
	*entity.Transfer
	debitEntry *entity.JournalEntry
}

// debit writes the DEBIT step of a new transfer, as the service does at the given moment.
func (e *booksEnv) debit(t *testing.T, source, destination string, amount int64, currency string, at time.Time) *transferInFlight {
	t.Helper()

	transfer, err := entity.NewTransfer(uuid.NewString(), source, destination, amount, currency, at)
	require.NoError(t, err)

	entry, err := transfer.DebitEntry(at)
	require.NoError(t, err)

	return &transferInFlight{Transfer: transfer, debitEntry: e.write(t, entry)}
}

// credit writes the CREDIT step of a transfer, which completes it.
func (e *booksEnv) credit(t *testing.T, transfer *transferInFlight) {
	t.Helper()

	entry, err := transfer.CreditEntry(justNow())
	require.NoError(t, err)

	e.write(t, entry)
}

// reverse writes the REVERSAL step of a transfer, which gives the money back.
func (e *booksEnv) reverse(t *testing.T, transfer *transferInFlight) {
	t.Helper()

	entry, err := transfer.debitEntry.Reversal(justNow())
	require.NoError(t, err)

	e.write(t, entry)
}

// forgePosting adds a posting to an entry that is already balanced, which unbalances it. The
// database refuses that, so the forgery switches the triggers of the table off while it writes,
// which is what a bug in a migration or a hand on the production database would amount to. With them
// off the balance kept on a customer account does not follow either, so a forgery there is found twice.
func (e *booksEnv) forgePosting(t *testing.T, entryID string, posting entity.Posting) {
	t.Helper()

	const insertPosting = `
		INSERT INTO postings (entry_id, account_id, currency, side, amount)
		VALUES ($1, $2, $3, $4, $5)`

	ctx := context.Background()
	args := []any{entryID, posting.AccountID, posting.Currency, string(posting.Side), posting.Amount}

	// With the triggers on, the entry is checked when the transaction commits, and refused
	refused, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = refused.Rollback(ctx) }()

	_, err = refused.Exec(ctx, insertPosting, args...)
	require.NoError(t, err)
	require.ErrorContains(t, refused.Commit(ctx), "does not balance", "The database must refuse the posting while its triggers are on")

	// USER switches off the triggers the migrations created, the constraint triggers included,
	// and leaves the foreign keys on
	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		_, err := tx.Exec(ctx, "ALTER TABLE postings DISABLE TRIGGER USER")
		require.NoError(t, err)

		_, err = tx.Exec(ctx, insertPosting, args...)
		require.NoError(t, err)

		_, err = tx.Exec(ctx, "ALTER TABLE postings ENABLE TRIGGER USER")
		require.NoError(t, err)
	})
}

// reconcile runs one pass and checks that what was alerted is what the report says.
func (e *booksEnv) reconcile(t *testing.T) entity.ReconciliationReport {
	t.Helper()

	before := justNow()

	report, err := e.reconciler.Run(context.Background())
	require.NoError(t, err)

	assert.False(t, report.CheckedAt.Before(before))
	assert.Equal(t, report.Findings(), e.alerter.alerted(), "Every finding of the pass is alerted")
	assert.Empty(t, e.alerter.failed())

	return report
}

func TestReconciler_Run_SoundBooks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		arrange func(t *testing.T, env *booksEnv)
		want    []entity.CurrencyBooks
	}{
		{
			name:    "a ledger with no postings",
			arrange: func(*testing.T, *booksEnv) {},
			want:    []entity.CurrencyBooks{},
		},
		{
			name: "deposits",
			arrange: func(t *testing.T, env *booksEnv) {
				t.Helper()

				env.deposit(t, "acc-a", 10_000, "BRL")
				env.deposit(t, "acc-b", 2_500, "BRL")
			},
			want: []entity.CurrencyBooks{{Currency: "BRL"}},
		},
		{
			name: "completed transfers",
			arrange: func(t *testing.T, env *booksEnv) {
				t.Helper()

				env.deposit(t, "acc-a", 10_000, "BRL")
				env.credit(t, env.debit(t, "acc-a", "acc-b", 1500, "BRL", justNow()))
				env.credit(t, env.debit(t, "acc-b", "acc-c", 700, "BRL", justNow()))
				env.credit(t, env.debit(t, "acc-a", "acc-c", 1, "BRL", longAgo(0)))
			},
			want: []entity.CurrencyBooks{{Currency: "BRL"}},
		},
		{
			name: "reversed transfers",
			arrange: func(t *testing.T, env *booksEnv) {
				t.Helper()

				env.deposit(t, "acc-a", 10_000, "BRL")
				env.reverse(t, env.debit(t, "acc-a", "acc-b", 1500, "BRL", justNow()))
				env.reverse(t, env.debit(t, "acc-a", "acc-b", 300, "BRL", longAgo(0)))
			},
			want: []entity.CurrencyBooks{{Currency: "BRL"}},
		},
		{
			name: "deposits, completed and reversed transfers in two currencies",
			arrange: func(t *testing.T, env *booksEnv) {
				t.Helper()

				env.deposit(t, "acc-a", 10_000, "BRL")
				env.deposit(t, "usd-a", 900, "USD")
				env.credit(t, env.debit(t, "acc-a", "acc-b", 1500, "BRL", justNow()))
				env.reverse(t, env.debit(t, "acc-b", "acc-a", 200, "BRL", justNow()))
				env.credit(t, env.debit(t, "usd-a", "usd-b", 450, "USD", justNow()))
				env.reverse(t, env.debit(t, "usd-a", "usd-b", 450, "USD", justNow()))
			},
			want: []entity.CurrencyBooks{{Currency: "BRL"}, {Currency: "USD"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newBooksEnv(t)
			tt.arrange(t, env)

			report := env.reconcile(t)

			// Sound books at rest: the postings sum to zero and the transit accounts are empty
			assert.Equal(t, tt.want, report.Books)
			assert.Empty(t, report.Findings())
			assert.False(t, report.Diverged())
		})
	}
}

func TestReconciler_Run_SagasInFlight(t *testing.T) {
	t.Parallel()

	t.Run("a saga between its debit and its credit explains the transit balance", func(t *testing.T) {
		t.Parallel()

		env := newBooksEnv(t)
		env.deposit(t, "acc-a", 10_000, "BRL")
		env.credit(t, env.debit(t, "acc-a", "acc-b", 400, "BRL", justNow()))
		env.debit(t, "acc-a", "acc-b", 1500, "BRL", justNow())
		env.debit(t, "acc-a", "acc-c", 250, "BRL", justNow())

		report := env.reconcile(t)

		assert.Equal(t, []entity.CurrencyBooks{
			{Currency: "BRL", TransitBalance: 1750, InFlightAmount: 1750, InFlightSagas: 2},
		}, report.Books)
		assert.Empty(t, report.Findings(), "Money in flight is where it should be")
		assert.False(t, report.Diverged())
	})

	t.Run("a saga debited before the grace period is a warning, not a divergence", func(t *testing.T) {
		t.Parallel()

		env := newBooksEnv(t)
		env.deposit(t, "acc-a", 10_000, "BRL")

		debitedAt := longAgo(0)
		stuck := env.debit(t, "acc-a", "acc-b", 1500, "BRL", debitedAt)
		env.debit(t, "acc-a", "acc-c", 250, "BRL", justNow())

		report := env.reconcile(t)

		assert.Equal(t, []entity.CurrencyBooks{
			{
				Currency: "BRL", TransitBalance: 1750, InFlightAmount: 1750, InFlightSagas: 2,
				StuckAmount: 1500, StuckSagas: 1, StuckSagaIDs: []string{stuck.ID}, OldestStuckAt: debitedAt,
			},
		}, report.Books)

		assert.Equal(t, []entity.Finding{
			{
				Kind: entity.FindingStuckSagas, Currency: "BRL", Expected: 0, Actual: 1500,
				Sagas: 1, SagaIDs: []string{stuck.ID}, OldestAt: debitedAt,
			},
		}, report.Findings())
		assert.False(t, report.Diverged(), "The money of a stuck saga is accounted for")
	})

	t.Run("a stuck saga stops being reported once it is credited or reversed", func(t *testing.T) {
		t.Parallel()

		env := newBooksEnv(t)
		env.deposit(t, "acc-a", 10_000, "BRL")

		credited := env.debit(t, "acc-a", "acc-b", 1500, "BRL", longAgo(0))
		reversed := env.debit(t, "acc-a", "acc-b", 600, "BRL", longAgo(1))

		require.Len(t, env.reconcile(t).Findings(), 1)

		env.credit(t, credited)
		env.reverse(t, reversed)
		env.alerter = &recordingAlerter{}
		env.reconciler = reconciliation.NewReconciler(postgres.NewReconciliationRepository(env.pool), env.alerter, never, grace)

		report := env.reconcile(t)

		assert.Equal(t, []entity.CurrencyBooks{{Currency: "BRL"}}, report.Books)
		assert.Empty(t, report.Findings())
	})

	t.Run("every stuck saga is counted and the oldest are named", func(t *testing.T) {
		t.Parallel()

		env := newBooksEnv(t)
		env.deposit(t, "acc-a", 10_000, "BRL")

		oldest := longAgo(0)

		var ids []string
		for i := range entity.StuckSagaSample + 2 {
			at := oldest.Add(time.Duration(i) * time.Second)
			ids = append(ids, env.debit(t, "acc-a", "acc-b", 100, "BRL", at).ID)
		}

		report := env.reconcile(t)

		require.Len(t, report.Books, 1)
		assert.EqualValues(t, entity.StuckSagaSample+2, report.Books[0].StuckSagas)
		assert.EqualValues(t, 100*(entity.StuckSagaSample+2), report.Books[0].StuckAmount)
		assert.Equal(t, ids[:entity.StuckSagaSample], report.Books[0].StuckSagaIDs)
		assert.Equal(t, oldest, report.Books[0].OldestStuckAt)
		assert.False(t, report.Diverged())
	})

	t.Run("without a grace period no saga is reported as stuck", func(t *testing.T) {
		t.Parallel()

		env := newBooksEnv(t)
		env.reconciler = reconciliation.NewReconciler(postgres.NewReconciliationRepository(env.pool), env.alerter, never, 0)
		env.deposit(t, "acc-a", 10_000, "BRL")
		env.debit(t, "acc-a", "acc-b", 1500, "BRL", longAgo(0))

		report := env.reconcile(t)

		assert.Equal(t, []entity.CurrencyBooks{
			{Currency: "BRL", TransitBalance: 1500, InFlightAmount: 1500, InFlightSagas: 1},
		}, report.Books)
		assert.Empty(t, report.Findings())
	})
}

func TestReconciler_Run_ForgedGlobalSum(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string

		// forged is the posting added to the DEBIT entry of a completed transfer of 1500 BRL.
		forged entity.Posting

		wantBooks    entity.CurrencyBooks
		wantFindings []entity.Finding
	}{
		{
			name:      "money created in a customer account",
			forged:    entity.CreditOf("acc-a", "BRL", 700),
			wantBooks: entity.CurrencyBooks{Currency: "BRL", PostingsSum: 700, CachedBalanceDrift: 700, DriftedAccounts: 1},
			wantFindings: []entity.Finding{
				{Kind: entity.FindingGlobalSum, Currency: "BRL", Expected: 0, Actual: 700},
				{Kind: entity.FindingCachedBalance, Currency: "BRL", Expected: 0, Actual: 700, Accounts: 1},
			},
		},
		{
			name:      "money destroyed in a customer account",
			forged:    entity.DebitOf("acc-a", "BRL", 300),
			wantBooks: entity.CurrencyBooks{Currency: "BRL", PostingsSum: -300, CachedBalanceDrift: 300, DriftedAccounts: 1},
			wantFindings: []entity.Finding{
				{Kind: entity.FindingGlobalSum, Currency: "BRL", Expected: 0, Actual: -300},
				{Kind: entity.FindingCachedBalance, Currency: "BRL", Expected: 0, Actual: 300, Accounts: 1},
			},
		},
		{
			name:      "money created in the transit account fails both checks",
			forged:    entity.CreditOf("transit:BRL", "BRL", 55),
			wantBooks: entity.CurrencyBooks{Currency: "BRL", PostingsSum: 55, TransitBalance: 55},
			wantFindings: []entity.Finding{
				{Kind: entity.FindingGlobalSum, Currency: "BRL", Expected: 0, Actual: 55},
				{Kind: entity.FindingTransitBalance, Currency: "BRL", Expected: 0, Actual: 55},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newBooksEnv(t)
			env.deposit(t, "acc-a", 10_000, "BRL")

			// A completed transfer opens the transit account and leaves the books sound
			completed := env.debit(t, "acc-a", "acc-b", 1500, "BRL", justNow())
			env.credit(t, completed)

			env.forgePosting(t, completed.debitEntry.ID, tt.forged)

			report := env.reconcile(t)

			assert.Equal(t, []entity.CurrencyBooks{tt.wantBooks}, report.Books)
			assert.Equal(t, tt.wantFindings, report.Findings())
			assert.True(t, report.Diverged())
			assert.Equal(t, tt.forged.Amount, max(report.Findings()[0].Difference(), -report.Findings()[0].Difference()),
				"The difference is exactly what was forged")
		})
	}
}

func TestReconciler_Run_TransitLeak(t *testing.T) {
	t.Parallel()

	// park moves money from a customer account into the transit account outside any saga. The
	// entry is balanced, so the database takes it, and no saga will ever take the money out.
	park := func(t *testing.T, env *booksEnv, amount int64) {
		t.Helper()

		entry, err := entity.NewJournalEntry("", "", "parked by mistake", []entity.Posting{
			entity.DebitOf("acc-a", "BRL", amount),
			entity.CreditOf("transit:BRL", "BRL", amount),
		}, justNow())
		require.NoError(t, err)

		env.write(t, entry)
	}

	tests := []struct {
		name        string
		arrange     func(t *testing.T, env *booksEnv)
		wantBooks   entity.CurrencyBooks
		wantFinding entity.Finding
	}{
		{
			name: "money left in the transit account with every saga concluded",
			arrange: func(t *testing.T, env *booksEnv) {
				t.Helper()

				env.credit(t, env.debit(t, "acc-a", "acc-b", 1500, "BRL", justNow()))
				park(t, env, 500)
			},
			wantBooks:   entity.CurrencyBooks{Currency: "BRL", TransitBalance: 500},
			wantFinding: entity.Finding{Kind: entity.FindingTransitBalance, Currency: "BRL", Expected: 0, Actual: 500},
		},
		{
			name: "more money in the transit account than the sagas in flight put there",
			arrange: func(t *testing.T, env *booksEnv) {
				t.Helper()

				env.debit(t, "acc-a", "acc-b", 1500, "BRL", justNow())
				park(t, env, 500)
			},
			wantBooks: entity.CurrencyBooks{
				Currency: "BRL", TransitBalance: 2000, InFlightAmount: 1500, InFlightSagas: 1,
			},
			wantFinding: entity.Finding{
				Kind: entity.FindingTransitBalance, Currency: "BRL", Expected: 1500, Actual: 2000, Sagas: 1,
			},
		},
		{
			name: "a saga both credited and reversed took its money out of the transit account twice",
			arrange: func(t *testing.T, env *booksEnv) {
				t.Helper()

				transfer := env.debit(t, "acc-a", "acc-b", 1500, "BRL", justNow())
				env.credit(t, transfer)
				env.reverse(t, transfer)
			},
			wantBooks:   entity.CurrencyBooks{Currency: "BRL", TransitBalance: -1500},
			wantFinding: entity.Finding{Kind: entity.FindingTransitBalance, Currency: "BRL", Expected: 0, Actual: -1500},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newBooksEnv(t)
			env.deposit(t, "acc-a", 10_000, "BRL")
			tt.arrange(t, env)

			report := env.reconcile(t)

			// Every entry is balanced, so only the transit check can see it
			assert.Equal(t, []entity.CurrencyBooks{tt.wantBooks}, report.Books)
			assert.Equal(t, []entity.Finding{tt.wantFinding}, report.Findings())
			assert.True(t, report.Diverged())
		})
	}
}

func TestReconciler_Run_ADivergenceInOneCurrencyDoesNotFlagTheOther(t *testing.T) {
	t.Parallel()

	env := newBooksEnv(t)

	// BRL: sound, with a saga in flight
	env.deposit(t, "acc-a", 10_000, "BRL")
	env.credit(t, env.debit(t, "acc-a", "acc-b", 1500, "BRL", justNow()))
	env.debit(t, "acc-a", "acc-b", 800, "BRL", justNow())

	// USD: a completed transfer, and 120 that came from nowhere
	env.deposit(t, "usd-a", 5_000, "USD")
	completed := env.debit(t, "usd-a", "usd-b", 2_000, "USD", justNow())
	env.credit(t, completed)
	env.forgePosting(t, completed.debitEntry.ID, entity.CreditOf("usd-b", "USD", 120))

	report := env.reconcile(t)

	assert.Equal(t, []entity.CurrencyBooks{
		{Currency: "BRL", TransitBalance: 800, InFlightAmount: 800, InFlightSagas: 1},
		{Currency: "USD", PostingsSum: 120, CachedBalanceDrift: 120, DriftedAccounts: 1},
	}, report.Books)

	assert.Equal(t, []entity.Finding{
		{Kind: entity.FindingGlobalSum, Currency: "USD", Expected: 0, Actual: 120},
		{Kind: entity.FindingCachedBalance, Currency: "USD", Expected: 0, Actual: 120, Accounts: 1},
	}, report.Findings())
	assert.True(t, report.Diverged())
}
