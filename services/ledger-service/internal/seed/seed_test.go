package seed_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/seed"
	"github.com/guttosm/x-wallet/services/ledger-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noon is the moment the seed of these tests runs.
var noon = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

// seededAccount is what the books must hold about one account after the seed.
type seededAccount struct {
	id       string
	kind     entity.AccountType
	status   entity.AccountStatus
	currency string
	balance  int64
	deposit  int64
}

// The accounts of the demo, written out here and not read from the seed, so a change to the
// seed that the README and docs/ledger.md do not follow fails a test. In ascending id order.
var seededAccounts = []seededAccount{
	{"acc-001", entity.AccountCustomer, entity.AccountActive, "BRL", 100_000, 100_000},
	{"acc-002", entity.AccountCustomer, entity.AccountActive, "BRL", 50_000, 50_000},
	{"acc-003", entity.AccountCustomer, entity.AccountActive, "BRL", 25_000, 25_000},
	{"acc-blocked", entity.AccountCustomer, entity.AccountBlocked, "BRL", 0, 0},
	{"acc-empty", entity.AccountCustomer, entity.AccountActive, "BRL", 0, 0},
	{"acc-usd", entity.AccountCustomer, entity.AccountActive, "USD", 10_000, 10_000},
	{"funding:BRL", entity.AccountSystem, entity.AccountActive, "BRL", -175_000, 0},
	{"funding:USD", entity.AccountSystem, entity.AccountActive, "USD", -10_000, 0},
}

// depositKeyOfAcc001 is the key the deposit of acc-001 has had since the first seed.
const depositKeyOfAcc001 = "2054cd55-5770-5cc7-b2d8-f25fcdadc3b1"

// seededDeposits is how many of the accounts receive a deposit: one journal entry each.
const seededDeposits = 4

type seedEnv struct {
	pool *pgxpool.Pool
	repo *postgres.LedgerRepository
}

// newSeedEnv starts one database, with the schema of the ledger and no accounts, for a test.
func newSeedEnv(t *testing.T) *seedEnv {
	t.Helper()

	return &seedEnv{
		pool: testutil.NewMigratedPostgresPool(t, migrations.FS),
		repo: postgres.NewLedgerRepository(),
	}
}

func (e *seedEnv) run(t *testing.T) []seed.Result {
	t.Helper()

	results, err := seed.Run(context.Background(), e.pool, e.repo, noon)
	require.NoError(t, err)

	return results
}

// inTx runs fn in a transaction and commits it.
func (e *seedEnv) inTx(t *testing.T, fn func(ctx context.Context, tx pgx.Tx)) {
	t.Helper()

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	fn(ctx, tx)

	require.NoError(t, tx.Commit(ctx))
}

func (e *seedEnv) findAccount(t *testing.T, id string) *entity.Account {
	t.Helper()

	var found *entity.Account

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		var err error
		found, err = e.repo.FindAccountForUpdate(ctx, tx, id)
		require.NoError(t, err)
	})

	return found
}

func (e *seedEnv) balance(t *testing.T, accountID string) int64 {
	t.Helper()

	var balance int64

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		var err error
		balance, err = e.repo.Balance(ctx, tx, accountID)
		require.NoError(t, err)
	})

	return balance
}

// count reads how many rows a table of the ledger holds.
func (e *seedEnv) count(t *testing.T, table string) int {
	t.Helper()

	var n int
	require.NoError(t, e.pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n))

	return n
}

// sums reads the sum of every posting of the ledger, credits minus debits, per currency.
func (e *seedEnv) sums(t *testing.T) map[string]int64 {
	t.Helper()

	rows, err := e.pool.Query(context.Background(), `
		SELECT currency, SUM(CASE side WHEN 'CREDIT' THEN amount ELSE -amount END)::BIGINT
		FROM postings
		GROUP BY currency`)
	require.NoError(t, err)

	sums := map[string]int64{}

	var (
		currency string
		sum      int64
	)

	_, err = pgx.ForEachRow(rows, []any{&currency, &sum}, func() error {
		sums[currency] = sum
		return nil
	})
	require.NoError(t, err)

	return sums
}

// assertSeeded checks the books hold exactly what one run of the seed leaves.
func (e *seedEnv) assertSeeded(t *testing.T) {
	t.Helper()

	assert.Equal(t, len(seededAccounts), e.count(t, "accounts"))
	assert.Equal(t, seededDeposits, e.count(t, "journal_entries"), "One entry per deposit")
	assert.Equal(t, 2*seededDeposits, e.count(t, "postings"), "Two sides per deposit")
	assert.Equal(t, map[string]int64{"BRL": 0, "USD": 0}, e.sums(t), "Money is moved, never created")

	for _, want := range seededAccounts {
		assert.Equal(t, want.balance, e.balance(t, want.id), "Balance of %s", want.id)
	}
}

func TestRun_SeedsTheDemoAccounts(t *testing.T) {
	t.Parallel()

	env := newSeedEnv(t)
	results := env.run(t)

	require.Len(t, results, len(seededAccounts))
	env.assertSeeded(t)

	for i, want := range seededAccounts {
		t.Run(want.id, func(t *testing.T) {
			t.Parallel()

			account := env.findAccount(t, want.id)
			require.NotNil(t, account, "The account is in the books")

			assert.Equal(t, want.kind, account.Type)
			assert.Equal(t, want.status, account.Status)
			assert.Equal(t, want.currency, account.Currency)
			assert.True(t, account.CreatedAt.Equal(noon))
			assert.Equal(t, want.balance, env.balance(t, want.id))

			result := results[i]
			assert.Equal(t, *account, result.Account, "The result is the account as the books hold it")
			assert.Equal(t, want.balance, result.Balance)
			assert.True(t, result.Created, "A first run opens every account")
			assert.Equal(t, want.deposit, result.Deposited)
			assert.Equal(t, want.status == entity.AccountBlocked, result.Blocked)
		})
	}
}

// A deposit is a balanced entry from the funding account of the currency, under the key of the
// account, so it can be found again and written only once.
func TestRun_DepositsAreKeyedEntries(t *testing.T) {
	t.Parallel()

	env := newSeedEnv(t)
	env.run(t)

	for _, want := range seededAccounts {
		t.Run(want.id, func(t *testing.T) {
			t.Parallel()

			var entry *entity.JournalEntry

			env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
				var err error
				entry, err = env.repo.FindEntryBySagaStep(ctx, tx, seed.DepositKey(want.id), seed.Step)
				require.NoError(t, err)
			})

			if want.deposit == 0 {
				assert.Nil(t, entry, "An account that receives nothing has no entry")
				return
			}

			require.NotNil(t, entry)
			assert.Equal(t, []entity.Posting{
				entity.DebitOf(seed.FundingAccountID(want.currency), want.currency, want.deposit),
				entity.CreditOf(want.id, want.currency, want.deposit),
			}, entry.Postings)
		})
	}
}

func TestRun_TwiceChangesNothing(t *testing.T) {
	t.Parallel()

	env := newSeedEnv(t)
	env.run(t)
	env.assertSeeded(t)

	results := env.run(t)
	env.assertSeeded(t)

	require.Len(t, results, len(seededAccounts))

	for i, want := range seededAccounts {
		result := results[i]

		assert.Equal(t, want.id, result.Account.ID)
		assert.Equal(t, want.status, result.Account.Status)
		assert.Equal(t, want.balance, result.Balance)
		assert.False(t, result.Created, "%s already existed", want.id)
		assert.Zero(t, result.Deposited, "%s already had its deposit", want.id)
		assert.False(t, result.Blocked, "%s was not blocked again", want.id)
	}
}

// Nothing is read before it is inserted, so seeds that run at the same time cannot both find
// an account without its deposit: the constraints let one of them write each row.
func TestRun_AtTheSameTime(t *testing.T) {
	t.Parallel()

	const runs = 6

	env := newSeedEnv(t)

	var (
		wg      sync.WaitGroup
		results = make([][]seed.Result, runs)
		errs    = make([]error, runs)
	)

	for i := range runs {
		wg.Go(func() {
			results[i], errs[i] = seed.Run(context.Background(), env.pool, env.repo, noon)
		})
	}

	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}

	env.assertSeeded(t)

	for i, want := range seededAccounts {
		var created, deposited int

		for _, run := range results {
			if run[i].Created {
				created++
			}

			if run[i].Deposited > 0 {
				deposited++
			}
		}

		assert.Equal(t, 1, created, "%s was opened by one run", want.id)

		if want.deposit > 0 {
			assert.Equal(t, 1, deposited, "%s received its deposit from one run", want.id)
		}
	}
}

// An account that is already in the books is kept, and only gets what it lacks.
func TestRun_KeepsAccountsThatExist(t *testing.T) {
	t.Parallel()

	env := newSeedEnv(t)
	earlier := noon.Add(-24 * time.Hour)

	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		for _, id := range []string{"acc-001", "acc-blocked"} {
			account, err := entity.NewAccount(id, entity.AccountCustomer, "BRL", earlier)
			require.NoError(t, err)
			require.NoError(t, env.repo.CreateAccount(ctx, tx, account))
		}
	})

	results := env.run(t)
	env.assertSeeded(t)

	tests := []struct {
		name        string
		index       int
		id          string
		wantDeposit int64
		wantBlocked bool
	}{
		{"an account without its deposit receives it", 0, "acc-001", 100_000, false},
		{"an active account meant to be blocked is blocked", 3, "acc-blocked", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result := results[tt.index]
			require.Equal(t, tt.id, result.Account.ID)

			assert.False(t, result.Created)
			assert.Equal(t, tt.wantDeposit, result.Deposited)
			assert.Equal(t, tt.wantBlocked, result.Blocked)
			assert.True(t, env.findAccount(t, tt.id).CreatedAt.Equal(earlier), "The account is the one that existed")
		})
	}
}

func TestRun_RefusesBooksItCannotBuildOn(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		id       string
		kind     entity.AccountType
		currency string
		blocked  bool
	}{
		{"a demo account in another currency", "acc-001", entity.AccountCustomer, "USD", false},
		{"a demo account of another type", "acc-002", entity.AccountSystem, "BRL", false},
		{"a funding account that is a customer account", "funding:BRL", entity.AccountCustomer, "BRL", false},
		{"a blocked account that is due a deposit", "acc-003", entity.AccountCustomer, "BRL", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSeedEnv(t)

			env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
				account, err := entity.NewAccount(tt.id, tt.kind, tt.currency, noon)
				require.NoError(t, err)

				if tt.blocked {
					account.Block()
				}

				require.NoError(t, env.repo.CreateAccount(ctx, tx, account))
			})

			results, err := seed.Run(context.Background(), env.pool, env.repo, noon)
			require.ErrorIs(t, err, seed.ErrConflict)
			assert.NotContains(t, err.Error(), tt.id, "The error ends up in the log, which names no account")
			assert.Nil(t, results)

			assert.Equal(t, 1, env.count(t, "accounts"), "The seed is one transaction: nothing of it stays")
			assert.Zero(t, env.count(t, "journal_entries"))
			assert.Zero(t, env.count(t, "postings"))
		})
	}
}

func TestRun_FailsWithoutTheSchema(t *testing.T) {
	t.Parallel()

	pool := testutil.NewPostgresPool(t)

	results, err := seed.Run(context.Background(), pool, postgres.NewLedgerRepository(), noon)
	require.Error(t, err)
	assert.NotErrorIs(t, err, seed.ErrConflict)
	assert.Nil(t, results)
}

func TestDepositKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		accountID string
	}{
		{"a customer account", "acc-001"},
		{"another customer account", "acc-002"},
		{"an id at the limit", "acc-0000000000000000000000000000000000000000000000000000000000000"},
	}

	keys := map[string]string{}

	for _, tt := range tests {
		key := seed.DepositKey(tt.accountID)

		assert.NotContains(t, keys, key, "Each account has a key of its own")
		keys[key] = tt.accountID
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key := seed.DepositKey(tt.accountID)

			parsed, err := uuid.Parse(key)
			require.NoError(t, err, "The key goes in saga_id, a UUID")
			assert.Equal(t, uuid.Version(5), parsed.Version())
			assert.Equal(t, key, seed.DepositKey(tt.accountID), "The same account always has the same key")
		})
	}
}

// The key of acc-001 is written out: a seed that derived another one would deposit a second
// time into every database that was already seeded.
func TestDepositKey_DoesNotChange(t *testing.T) {
	t.Parallel()

	assert.Equal(t, depositKeyOfAcc001, seed.DepositKey("acc-001"))
}

func TestFundingAccountID(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "funding:BRL", seed.FundingAccountID("BRL"))
	assert.Equal(t, "funding:USD", seed.FundingAccountID("USD"))
}

func TestRequested(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
		want bool
	}{
		{"the seed argument", []string{"/service", "seed"}, true},
		{"no argument starts the service", []string{"/service"}, false},
		{"another argument", []string{"/service", "healthcheck"}, false},
		{"the argument in another position", []string{"/service", "run", "seed"}, false},
		{"no command line at all", nil, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, seed.Requested(tt.args))
		})
	}
}
