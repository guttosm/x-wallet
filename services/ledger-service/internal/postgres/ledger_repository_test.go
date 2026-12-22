package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/ledger-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noon is the moment the accounts of these tests are opened and their entries written.
var noon = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

type ledgerEnv struct {
	pool *pgxpool.Pool
	repo *postgres.LedgerRepository
}

// newLedgerEnv starts one database for a test. The cases that share it each have accounts of their own.
func newLedgerEnv(t *testing.T) *ledgerEnv {
	t.Helper()

	return &ledgerEnv{
		pool: testutil.NewMigratedPostgresPool(t, migrations.FS),
		repo: postgres.NewLedgerRepository(),
	}
}

// inTx runs fn in a transaction and commits it.
func (e *ledgerEnv) inTx(t *testing.T, fn func(ctx context.Context, tx pgx.Tx)) {
	t.Helper()

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	fn(ctx, tx)

	require.NoError(t, tx.Commit(ctx))
}

// createAccount opens an account in a transaction of its own.
func (e *ledgerEnv) createAccount(t *testing.T, id string, accountType entity.AccountType, currency string) *entity.Account {
	t.Helper()

	account, err := entity.NewAccount(id, accountType, currency, noon)
	require.NoError(t, err)

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		require.NoError(t, e.repo.CreateAccount(ctx, tx, account))
	})

	return account
}

// saveEntry writes a balanced entry in a transaction of its own.
func (e *ledgerEnv) saveEntry(t *testing.T, sagaID, step string, postings ...entity.Posting) *entity.JournalEntry {
	t.Helper()

	entry, err := entity.NewJournalEntry(sagaID, step, "a movement", postings, noon)
	require.NoError(t, err)

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		require.NoError(t, e.repo.SaveEntry(ctx, tx, entry))
	})

	return entry
}

func (e *ledgerEnv) findAccount(t *testing.T, id string) *entity.Account {
	t.Helper()

	var found *entity.Account

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		var err error
		found, err = e.repo.FindAccountForUpdate(ctx, tx, id)
		require.NoError(t, err)
	})

	return found
}

func (e *ledgerEnv) balance(t *testing.T, accountID string) int64 {
	t.Helper()

	var balance int64

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		var err error
		balance, err = e.repo.Balance(ctx, tx, accountID)
		require.NoError(t, err)
	})

	return balance
}

// entryCount reads how many journal entries an id really left behind.
func (e *ledgerEnv) entryCount(t *testing.T, entryID string) int {
	t.Helper()

	var n int
	require.NoError(t, e.pool.QueryRow(context.Background(),
		"SELECT count(*) FROM journal_entries WHERE id = $1", entryID).Scan(&n))

	return n
}

func TestLedgerRepository_CreateAndFindAccount(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	tests := []struct {
		name        string
		id          string
		accountType entity.AccountType
	}{
		{"a customer account is read back as it was opened", "acc-customer", entity.AccountCustomer},
		{"a system account is read back as it was opened", "transit", entity.AccountSystem},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			account := env.createAccount(t, tt.id, tt.accountType, "BRL")

			found := env.findAccount(t, tt.id)
			require.NotNil(t, found)

			assert.Equal(t, account, found)
			assert.Equal(t, time.UTC, found.CreatedAt.Location())
		})
	}
}

func TestLedgerRepository_FindAccountForUpdate_NoAccount(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	assert.Nil(t, env.findAccount(t, "acc-nobody"))
}

func TestLedgerRepository_CreateAccount_AccountIsOpenedOnce(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	account := env.createAccount(t, "acc-once", entity.AccountCustomer, "BRL")

	ctx := context.Background()
	tx, err := env.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	again, err := entity.NewAccount("acc-once", entity.AccountSystem, "USD", noon)
	require.NoError(t, err)

	require.Error(t, env.repo.CreateAccount(ctx, tx, again))
	require.NoError(t, tx.Rollback(ctx))

	assert.Equal(t, account, env.findAccount(t, "acc-once"), "The first account stands")
}

// The balance of each account is derived from the postings, through the view, and the entries of
// the transfer saga keep the transit account at zero once both sides are posted.
func TestLedgerRepository_Balance_IsDerivedFromPostings(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	env.createAccount(t, "acc-a", entity.AccountCustomer, "BRL")
	env.createAccount(t, "acc-b", entity.AccountCustomer, "BRL")
	env.createAccount(t, "acc-quiet", entity.AccountCustomer, "BRL")
	env.createAccount(t, "transit", entity.AccountSystem, "BRL")
	env.createAccount(t, "cash", entity.AccountSystem, "BRL")

	// A deposit, then the two steps of a transfer of 1500 from acc-a to acc-b
	env.saveEntry(t, "", "",
		entity.DebitOf("cash", "BRL", 10_000),
		entity.CreditOf("acc-a", "BRL", 10_000))

	saga := uuid.NewString()
	env.saveEntry(t, saga, "DEBIT",
		entity.DebitOf("acc-a", "BRL", 1500),
		entity.CreditOf("transit", "BRL", 1500))
	env.saveEntry(t, saga, "CREDIT",
		entity.DebitOf("transit", "BRL", 1500),
		entity.CreditOf("acc-b", "BRL", 1500))

	assert.EqualValues(t, 8500, env.balance(t, "acc-a"))
	assert.EqualValues(t, 1500, env.balance(t, "acc-b"))
	assert.EqualValues(t, 0, env.balance(t, "transit"), "The transit account is zero at rest")
	assert.EqualValues(t, -10_000, env.balance(t, "cash"), "A system account may be negative")
	assert.EqualValues(t, 0, env.balance(t, "acc-quiet"), "An account with no postings has a balance of zero")
}

func TestLedgerRepository_Balance_UnknownAccount(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		_, err := env.repo.Balance(ctx, tx, "acc-nobody")
		require.Error(t, err, "An account that does not exist has no balance, not a balance of zero")
	})
}

func TestLedgerRepository_SaveEntry_SagaStepWritesOnce(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	t.Run("a redelivered step is refused", func(t *testing.T) {
		t.Parallel()

		env.createAccount(t, "acc-once", entity.AccountCustomer, "BRL")
		env.createAccount(t, "transit-once", entity.AccountSystem, "BRL")

		saga := uuid.NewString()
		env.saveEntry(t, saga, "DEBIT",
			entity.DebitOf("transit-once", "BRL", 1500),
			entity.CreditOf("acc-once", "BRL", 1500))

		ctx := context.Background()
		tx, err := env.pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		again, err := entity.NewJournalEntry(saga, "DEBIT", "the same step again", []entity.Posting{
			entity.DebitOf("transit-once", "BRL", 1500),
			entity.CreditOf("acc-once", "BRL", 1500),
		}, noon)
		require.NoError(t, err)

		require.Error(t, env.repo.SaveEntry(ctx, tx, again))
		require.NoError(t, tx.Rollback(ctx))

		assert.Zero(t, env.entryCount(t, again.ID))
		assert.EqualValues(t, 1500, env.balance(t, "acc-once"), "The money moved once")
	})

	t.Run("another step of the same saga is written", func(t *testing.T) {
		t.Parallel()

		env.createAccount(t, "acc-steps", entity.AccountCustomer, "BRL")
		env.createAccount(t, "transit-steps", entity.AccountSystem, "BRL")

		saga := uuid.NewString()
		env.saveEntry(t, saga, "DEBIT",
			entity.DebitOf("transit-steps", "BRL", 1500),
			entity.CreditOf("acc-steps", "BRL", 1500))
		env.saveEntry(t, saga, "CREDIT",
			entity.DebitOf("acc-steps", "BRL", 500),
			entity.CreditOf("transit-steps", "BRL", 500))

		assert.EqualValues(t, 1000, env.balance(t, "acc-steps"))
	})

	t.Run("entries outside a saga do not share the once rule", func(t *testing.T) {
		t.Parallel()

		env.createAccount(t, "acc-free", entity.AccountCustomer, "BRL")
		env.createAccount(t, "transit-free", entity.AccountSystem, "BRL")

		first := env.saveEntry(t, "", "",
			entity.DebitOf("transit-free", "BRL", 100),
			entity.CreditOf("acc-free", "BRL", 100))
		second := env.saveEntry(t, "", "",
			entity.DebitOf("transit-free", "BRL", 100),
			entity.CreditOf("acc-free", "BRL", 100))

		assert.Equal(t, 1, env.entryCount(t, first.ID))
		assert.Equal(t, 1, env.entryCount(t, second.ID))
	})
}

// The entity refuses these entries before they reach the database; here they are written by hand
// to prove that the database refuses them again, as ADR-0012 requires.
func TestLedgerRepository_TheDatabaseRefusesWhatTheEntityRefuses(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	env.createAccount(t, "acc-a", entity.AccountCustomer, "BRL")
	env.createAccount(t, "acc-b", entity.AccountCustomer, "BRL")

	// posting is one hand-written row of an entry
	type posting struct {
		accountID string
		currency  string
		side      string
		amount    int64
	}

	tests := []struct {
		name     string
		postings []posting
	}{
		{
			name: "postings that do not balance",
			postings: []posting{
				{"acc-a", "BRL", "DEBIT", 1500},
				{"acc-b", "BRL", "CREDIT", 1400},
			},
		},
		{
			name:     "an entry with one posting only",
			postings: []posting{{"acc-a", "BRL", "DEBIT", 1500}},
		},
		{
			name:     "an entry with no postings at all",
			postings: []posting{},
		},
		{
			name: "an amount of zero",
			postings: []posting{
				{"acc-a", "BRL", "DEBIT", 0},
				{"acc-b", "BRL", "CREDIT", 0},
			},
		},
		{
			name: "a side that does not exist",
			postings: []posting{
				{"acc-a", "BRL", "HOLD", 1500},
				{"acc-b", "BRL", "CREDIT", 1500},
			},
		},
		{
			name: "a posting in another currency than its account",
			postings: []posting{
				{"acc-a", "USD", "DEBIT", 1500},
				{"acc-b", "USD", "CREDIT", 1500},
			},
		},
		{
			name: "a posting of an account that does not exist",
			postings: []posting{
				{"acc-ghost", "BRL", "DEBIT", 1500},
				{"acc-b", "BRL", "CREDIT", 1500},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			entryID := uuid.NewString()

			tx, err := env.pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()

			_, err = tx.Exec(ctx,
				"INSERT INTO journal_entries (id, description, created_at) VALUES ($1, 'written by hand', $2)",
				entryID, noon)
			require.NoError(t, err)

			for _, p := range tt.postings {
				if _, err = tx.Exec(ctx,
					"INSERT INTO postings (entry_id, account_id, currency, side, amount) VALUES ($1, $2, $3, $4, $5)",
					entryID, p.accountID, p.currency, p.side, p.amount); err != nil {
					break
				}
			}

			// The sums are checked when the transaction commits; the rest fails on the insert
			if err == nil {
				err = tx.Commit(ctx)
			}

			require.Error(t, err)
			assert.Zero(t, env.entryCount(t, entryID), "The refused entry left nothing behind")
		})
	}
}

func TestLedgerRepository_TheLedgerIsAppendOnly(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	env.createAccount(t, "acc-a", entity.AccountCustomer, "BRL")
	env.createAccount(t, "transit", entity.AccountSystem, "BRL")

	entry := env.saveEntry(t, "", "",
		entity.DebitOf("transit", "BRL", 1500),
		entity.CreditOf("acc-a", "BRL", 1500))

	tests := []struct {
		name string
		sql  string
	}{
		{"an entry cannot be changed", "UPDATE journal_entries SET description = 'fixed' WHERE id = $1"},
		{"an entry cannot be removed", "DELETE FROM journal_entries WHERE id = $1"},
		{"a posting cannot be changed", "UPDATE postings SET amount = 1 WHERE entry_id = $1"},
		{"a posting cannot be removed", "DELETE FROM postings WHERE entry_id = $1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := env.pool.Exec(context.Background(), tt.sql, entry.ID)

			require.ErrorContains(t, err, "append-only")
			assert.EqualValues(t, 1500, env.balance(t, "acc-a"), "The books did not move")
		})
	}
}

func TestLedgerRepository_SaveEntry_RolledBackEntryLeavesNoBalance(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	env.createAccount(t, "acc-a", entity.AccountCustomer, "BRL")
	env.createAccount(t, "transit", entity.AccountSystem, "BRL")

	entry, err := entity.NewJournalEntry("", "", "undone", []entity.Posting{
		entity.DebitOf("transit", "BRL", 1500),
		entity.CreditOf("acc-a", "BRL", 1500),
	}, noon)
	require.NoError(t, err)

	ctx := context.Background()
	tx, err := env.pool.Begin(ctx)
	require.NoError(t, err)

	require.NoError(t, env.repo.SaveEntry(ctx, tx, entry))
	require.NoError(t, tx.Rollback(ctx))

	assert.Zero(t, env.entryCount(t, entry.ID))
	assert.Zero(t, env.balance(t, "acc-a"))
}

func TestLedgerRepository_EnsureAccount(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	transit, err := entity.NewTransitAccount("BRL", noon)
	require.NoError(t, err)

	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		opened, err := env.repo.EnsureAccount(ctx, tx, transit)
		require.NoError(t, err)
		assert.True(t, opened)
	})

	// The same account ensured again, even with other data, leaves the first exactly as it is
	changed, err := entity.NewAccount(transit.ID, entity.AccountSystem, "BRL", noon.Add(time.Hour))
	require.NoError(t, err)
	changed.Status = entity.AccountBlocked

	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		opened, err := env.repo.EnsureAccount(ctx, tx, changed)
		require.NoError(t, err)
		assert.False(t, opened, "There was one already")
	})

	assert.Equal(t, transit, env.findAccount(t, transit.ID), "The first account stands")
}

func TestLedgerRepository_FindAccountForUpdate(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	account := env.createAccount(t, "acc-locked", entity.AccountCustomer, "BRL")

	t.Run("reads the account it locks", func(t *testing.T) {
		t.Parallel()

		env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
			found, err := env.repo.FindAccountForUpdate(ctx, tx, "acc-locked")
			require.NoError(t, err)
			assert.Equal(t, account, found)
		})
	})

	t.Run("an account that does not exist is nil, and locks nothing", func(t *testing.T) {
		t.Parallel()

		env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
			found, err := env.repo.FindAccountForUpdate(ctx, tx, "acc-nobody")
			require.NoError(t, err)
			assert.Nil(t, found)
		})
	})

	t.Run("a second transaction waits for the lock", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()

		first, err := env.pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = first.Rollback(ctx) }()

		_, err = env.repo.FindAccountForUpdate(ctx, first, "acc-locked")
		require.NoError(t, err)

		// The second transaction gives up instead of waiting, which proves the row is held
		second, err := env.pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = second.Rollback(ctx) }()

		_, err = second.Exec(ctx, "SET LOCAL lock_timeout = '100ms'")
		require.NoError(t, err)

		_, err = env.repo.FindAccountForUpdate(ctx, second, "acc-locked")
		require.ErrorContains(t, err, "lock timeout")
	})
}

// saveTransfer records what a saga asked in a transaction of its own.
func (e *ledgerEnv) saveTransfer(t *testing.T, transfer *entity.Transfer) {
	t.Helper()

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		require.NoError(t, e.repo.SaveTransfer(ctx, tx, transfer))
	})
}

func TestLedgerRepository_SaveAndFindTransfer(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	transfer, err := entity.NewTransfer(uuid.NewString(), "acc-001", "acc-002", 1500, "BRL", noon)
	require.NoError(t, err)
	env.saveTransfer(t, transfer)

	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		locked, err := env.repo.FindTransferForUpdate(ctx, tx, transfer.ID)
		require.NoError(t, err)
		assert.Equal(t, transfer, locked)
	})
}

func TestLedgerRepository_SaveTransfer_FirstRecordWins(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	transfer, err := entity.NewTransfer(uuid.NewString(), "acc-001", "acc-002", 1500, "BRL", noon)
	require.NoError(t, err)
	env.saveTransfer(t, transfer)

	// The same transfer replayed with other data records nothing: the first record wins
	altered, err := entity.NewTransfer(transfer.ID, "acc-thief", "acc-002", 9999, "BRL", noon)
	require.NoError(t, err)
	env.saveTransfer(t, altered)

	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		found, err := env.repo.FindTransferForUpdate(ctx, tx, transfer.ID)
		require.NoError(t, err)
		assert.Equal(t, transfer, found)
	})
}

func TestLedgerRepository_FindTransferForUpdate_Nothing(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	tests := []struct {
		name string
		id   string
	}{
		{"a transfer this ledger never learned", uuid.NewString()},
		{"an id that is not a UUID", "transfer-1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
				locked, err := env.repo.FindTransferForUpdate(ctx, tx, tt.id)
				require.NoError(t, err)
				assert.Nil(t, locked)
			})
		})
	}
}

func TestLedgerRepository_FindEntryBySagaStep(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	env.createAccount(t, "acc-steps-a", entity.AccountCustomer, "BRL")
	env.createAccount(t, "transit-steps-a", entity.AccountSystem, "BRL")

	saga := uuid.NewString()
	saved := env.saveEntry(t, saga, "DEBIT",
		entity.DebitOf("acc-steps-a", "BRL", 1500),
		entity.CreditOf("transit-steps-a", "BRL", 1500))

	t.Run("the entry of a step comes back with its postings in order", func(t *testing.T) {
		t.Parallel()

		env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
			found, err := env.repo.FindEntryBySagaStep(ctx, tx, saga, "DEBIT")
			require.NoError(t, err)
			require.NotNil(t, found)

			assert.Equal(t, saved.ID, found.ID)
			assert.Equal(t, saga, found.SagaID)
			assert.Equal(t, "DEBIT", found.Step)
			assert.Empty(t, found.ReversesEntryID)
			assert.Equal(t, saved.Postings, found.Postings)
			assert.Equal(t, time.UTC, found.CreatedAt.Location())
		})
	})

	t.Run("a reversal comes back naming the entry it undoes", func(t *testing.T) {
		t.Parallel()

		reversal, err := saved.Reversal(noon)
		require.NoError(t, err)

		env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
			require.NoError(t, env.repo.SaveEntry(ctx, tx, reversal))
		})

		env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
			found, err := env.repo.FindEntryBySagaStep(ctx, tx, saga, "REVERSAL")
			require.NoError(t, err)
			require.NotNil(t, found)

			assert.Equal(t, saved.ID, found.ReversesEntryID)
			assert.Equal(t, reversal.Postings, found.Postings)
		})
	})

	t.Run("a step that wrote nothing is nil", func(t *testing.T) {
		t.Parallel()

		env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
			found, err := env.repo.FindEntryBySagaStep(ctx, tx, saga, "CREDIT")
			require.NoError(t, err)
			assert.Nil(t, found)
		})
	})

	t.Run("a saga id that is not a UUID is nil", func(t *testing.T) {
		t.Parallel()

		env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
			found, err := env.repo.FindEntryBySagaStep(ctx, tx, "saga-1", "DEBIT")
			require.NoError(t, err)
			assert.Nil(t, found)
		})
	})
}

// TestLedgerRepository_Balance_MatchesThePostings checks both ways a balance is read, the one kept
// on a customer account and the one added up for a system account, against the postings.
func TestLedgerRepository_Balance_MatchesThePostings(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	env.createAccount(t, "acc-a", entity.AccountCustomer, "BRL")
	env.createAccount(t, "acc-b", entity.AccountCustomer, "BRL")
	env.createAccount(t, "cash", entity.AccountSystem, "BRL")

	env.saveEntry(t, "", "", entity.DebitOf("cash", "BRL", 1000), entity.CreditOf("acc-a", "BRL", 1000))
	env.saveEntry(t, "", "", entity.DebitOf("acc-a", "BRL", 300), entity.CreditOf("acc-b", "BRL", 300))

	for accountID, want := range map[string]int64{"acc-a": 700, "acc-b": 300, "cash": -1000} {
		assert.Equal(t, want, env.balance(t, accountID), accountID)

		var derived int64
		require.NoError(t, env.pool.QueryRow(context.Background(),
			"SELECT balance FROM account_balances WHERE account_id = $1", accountID).Scan(&derived))
		assert.Equal(t, derived, env.balance(t, accountID), accountID)
	}

	// An entry that is rolled back takes its part of the balance with it
	ctx := context.Background()

	tx, err := env.pool.Begin(ctx)
	require.NoError(t, err)

	entry, err := entity.NewJournalEntry("", "", "rolled back", []entity.Posting{
		entity.DebitOf("acc-a", "BRL", 1), entity.CreditOf("acc-b", "BRL", 1),
	}, noon)
	require.NoError(t, err)
	require.NoError(t, env.repo.SaveEntry(ctx, tx, entry))
	require.NoError(t, tx.Rollback(ctx))

	assert.EqualValues(t, 700, env.balance(t, "acc-a"))
}
