package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/fraud-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noon is the moment the transfers of these tests are requested around.
var noon = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

type repoEnv struct {
	pool *pgxpool.Pool
	repo *postgres.DecisionRepository
}

// newRepoEnv starts one database for a test. The cases that share it each have accounts of their own.
func newRepoEnv(t *testing.T) *repoEnv {
	t.Helper()

	return &repoEnv{
		pool: testutil.NewMigratedPostgresPool(t, migrations.FS),
		repo: postgres.NewDecisionRepository(),
	}
}

// inTx runs fn in a transaction and commits it.
func (e *repoEnv) inTx(t *testing.T, fn func(ctx context.Context, tx pgx.Tx)) {
	t.Helper()

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	fn(ctx, tx)

	require.NoError(t, tx.Commit(ctx))
}

// save stores a decision in a transaction of its own.
func (e *repoEnv) save(t *testing.T, decision *entity.Decision) {
	t.Helper()

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		require.NoError(t, e.repo.Save(ctx, tx, decision))
	})
}

func (e *repoEnv) find(t *testing.T, transferID string) *entity.Decision {
	t.Helper()

	var found *entity.Decision

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		var err error
		found, err = e.repo.FindByTransferID(ctx, tx, transferID)
		require.NoError(t, err)
	})

	return found
}

func (e *repoEnv) dailyTotal(t *testing.T, accountID, currency string, day time.Time) int64 {
	t.Helper()

	var total int64

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		var err error
		total, err = e.repo.DailyTotal(ctx, tx, accountID, currency, day)
		require.NoError(t, err)
	})

	return total
}

// transferCount reads how many approved transfers the total of a day is made of.
func (e *repoEnv) transferCount(t *testing.T, accountID, currency string, day time.Time) int {
	t.Helper()

	var count int
	require.NoError(t, e.pool.QueryRow(context.Background(),
		"SELECT coalesce(sum(transfer_count), 0)::int FROM daily_totals WHERE account_id = $1 AND day = $2 AND currency = $3",
		accountID, day, currency).Scan(&count))

	return count
}

func (e *repoEnv) countApproved(t *testing.T, accountID string, after, before time.Time) int {
	t.Helper()

	var n int

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		var err error
		n, err = e.repo.CountApproved(ctx, tx, accountID, after, before)
		require.NoError(t, err)
	})

	return n
}

// waiting counts the transactions that are waiting for the lock of an account. pg_locks shows the
// locks of the whole server, which the tests share, so only the ones of this database are counted.
//
// It is polled off the goroutine of the test, where a failure may be recorded but not stop the test.
func (e *repoEnv) waiting(t *testing.T) int {
	t.Helper()

	var n int
	assert.NoError(t, e.pool.QueryRow(context.Background(), `
		SELECT count(*) FROM pg_locks
		WHERE locktype = 'advisory' AND NOT granted
		  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).Scan(&n))

	return n
}

func approved(accountID string, amount int64, currency string, requestedAt time.Time) *entity.Decision {
	return &entity.Decision{
		TransferID:  uuid.NewString(),
		AccountID:   accountID,
		Amount:      amount,
		Currency:    currency,
		RequestedAt: requestedAt,
		Status:      entity.DecisionApproved,
		DecidedAt:   requestedAt.Add(time.Second),
	}
}

func rejected(accountID string, amount int64, currency string, requestedAt time.Time, rule entity.Rule) *entity.Decision {
	decision := approved(accountID, amount, currency, requestedAt)
	decision.Status = entity.DecisionRejected
	decision.Rule = rule
	decision.Reason = rule.Reason()

	return decision
}

func TestDecisionRepository_SaveAndFind(t *testing.T) {
	t.Parallel()

	env := newRepoEnv(t)

	tests := []struct {
		name       string
		decision   *entity.Decision
		wantReason string
	}{
		{
			name:     "an approved decision is read back as it was saved",
			decision: approved("acc-approved", 1500, "BRL", noon),
		},
		{
			name:       "a rejected decision keeps its rule and reason",
			decision:   rejected("acc-rejected", 1500, "BRL", noon, entity.RuleVelocity),
			wantReason: "too many transfers in a short period",
		},
		{
			name:     "times are read back in UTC",
			decision: approved("acc-zone", 1500, "BRL", noon.In(time.FixedZone("BRT", -3*60*60))),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env.save(t, tt.decision)

			found := env.find(t, tt.decision.TransferID)
			require.NotNil(t, found)

			// The same moments, whatever the zone they were saved in
			want := *tt.decision
			want.RequestedAt, want.DecidedAt = want.RequestedAt.UTC(), want.DecidedAt.UTC()

			assert.Equal(t, &want, found)
			assert.Equal(t, tt.wantReason, found.Reason)
			assert.Equal(t, time.UTC, found.RequestedAt.Location())
			assert.True(t, found.RequestedAt.Equal(noon))
		})
	}
}

func TestDecisionRepository_Find_NoDecision(t *testing.T) {
	t.Parallel()

	env := newRepoEnv(t)

	tests := []struct {
		name       string
		transferID string
	}{
		{"a transfer nobody decided", uuid.NewString()},
		{"an id that is not a UUID is no transfer", "transfer-1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Nil(t, env.find(t, tt.transferID))
		})
	}
}

func TestDecisionRepository_Save_TransferIsDecidedOnlyOnce(t *testing.T) {
	t.Parallel()

	env := newRepoEnv(t)

	decision := approved("acc-once", 1500, "BRL", noon)
	env.save(t, decision)

	ctx := context.Background()
	tx, err := env.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	again := rejected("acc-once", 1500, "BRL", noon, entity.RuleDailyLimit)
	again.TransferID = decision.TransferID

	require.Error(t, env.repo.Save(ctx, tx, again))
	require.NoError(t, tx.Rollback(ctx))

	assert.Equal(t, decision, env.find(t, decision.TransferID), "The first decision stands")
	assert.EqualValues(t, 1500, env.dailyTotal(t, "acc-once", "BRL", decision.Day()))
}

// The database refuses a decision that contradicts itself.
func TestDecisionRepository_Save_ContradictoryDecision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		status   entity.DecisionStatus
		rule     entity.Rule
		reason   string
		amount   int64
		currency string
	}{
		{name: "approved with a rule", status: entity.DecisionApproved, rule: entity.RuleDailyLimit, amount: 1500, currency: "BRL"},
		{name: "approved with a reason", status: entity.DecisionApproved, reason: "daily limit exceeded", amount: 1500, currency: "BRL"},
		{name: "rejected without a rule", status: entity.DecisionRejected, reason: "daily limit exceeded", amount: 1500, currency: "BRL"},
		{name: "rejected without a reason", status: entity.DecisionRejected, rule: entity.RuleDailyLimit, amount: 1500, currency: "BRL"},
		{name: "unknown status", status: "MAYBE", amount: 1500, currency: "BRL"},
		{name: "no amount", status: entity.DecisionApproved, amount: 0, currency: "BRL"},
		{name: "currency that is not a code", status: entity.DecisionApproved, amount: 1500, currency: "real"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// A database of its own: the total that is read back can only be the one of this decision
			env := newRepoEnv(t)

			decision := approved("acc-bad", tt.amount, tt.currency, noon)
			decision.Status, decision.Rule, decision.Reason = tt.status, tt.rule, tt.reason

			ctx := context.Background()
			tx, err := env.pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()

			require.Error(t, env.repo.Save(ctx, tx, decision))
			require.NoError(t, tx.Rollback(ctx))

			assert.Nil(t, env.find(t, decision.TransferID))
			assert.Zero(t, env.dailyTotal(t, "acc-bad", "BRL", noon))
		})
	}
}

func TestDecisionRepository_DailyTotal(t *testing.T) {
	t.Parallel()

	env := newRepoEnv(t)

	today := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	yesterday := today.AddDate(0, 0, -1)
	tomorrow := today.AddDate(0, 0, 1)

	// total is what an account sent on a day in one currency, and in how many transfers
	type total struct {
		accountID string
		currency  string
		day       time.Time
		amount    int64
		transfers int
	}

	tests := []struct {
		name      string
		decisions []*entity.Decision
		want      []total
	}{
		{
			name: "an account that sent nothing",
			want: []total{{"acc-quiet", "BRL", today, 0, 0}},
		},
		{
			name: "approved transfers of a day add up",
			decisions: []*entity.Decision{
				approved("acc-sum", 1500, "BRL", noon),
				approved("acc-sum", 2500, "BRL", noon.Add(time.Hour)),
				approved("acc-sum", 1000, "BRL", noon.Add(2*time.Hour)),
			},
			want: []total{{"acc-sum", "BRL", today, 5000, 3}},
		},
		{
			name: "rejected transfers move no money and are left out",
			decisions: []*entity.Decision{
				approved("acc-mixed", 1500, "BRL", noon),
				rejected("acc-mixed", 900_000, "BRL", noon.Add(time.Minute), entity.RuleTransferLimit),
			},
			want: []total{{"acc-mixed", "BRL", today, 1500, 1}},
		},
		{
			name: "an account with only rejected transfers has no total",
			decisions: []*entity.Decision{
				rejected("acc-refused", 900_000, "BRL", noon, entity.RuleTransferLimit),
			},
			want: []total{{"acc-refused", "BRL", today, 0, 0}},
		},
		{
			name: "each day has a total of its own, split at midnight UTC",
			decisions: []*entity.Decision{
				approved("acc-days", 100, "BRL", today.Add(-time.Microsecond)),
				approved("acc-days", 200, "BRL", today),
				approved("acc-days", 300, "BRL", tomorrow.Add(-time.Microsecond)),
				approved("acc-days", 400, "BRL", tomorrow),
			},
			want: []total{
				{"acc-days", "BRL", yesterday, 100, 1},
				{"acc-days", "BRL", today, 500, 2},
				{"acc-days", "BRL", tomorrow, 400, 1},
			},
		},
		{
			name: "each currency has a total of its own",
			decisions: []*entity.Decision{
				approved("acc-currencies", 1500, "BRL", noon),
				approved("acc-currencies", 700, "USD", noon),
			},
			want: []total{
				{"acc-currencies", "BRL", today, 1500, 1},
				{"acc-currencies", "USD", today, 700, 1},
				{"acc-currencies", "EUR", today, 0, 0},
			},
		},
		{
			name: "each account has a total of its own",
			decisions: []*entity.Decision{
				approved("acc-one", 1500, "BRL", noon),
				approved("acc-two", 700, "BRL", noon),
			},
			want: []total{
				{"acc-one", "BRL", today, 1500, 1},
				{"acc-two", "BRL", today, 700, 1},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for _, decision := range tt.decisions {
				env.save(t, decision)
			}

			for _, want := range tt.want {
				assert.Equal(t, want.amount, env.dailyTotal(t, want.accountID, want.currency, want.day),
					"%s sent in %s on %s", want.accountID, want.currency, want.day.Format(time.DateOnly))
				assert.Equal(t, want.transfers, env.transferCount(t, want.accountID, want.currency, want.day),
					"Transfers of %s in %s on %s", want.accountID, want.currency, want.day.Format(time.DateOnly))
			}
		})
	}
}

func TestDecisionRepository_DailyTotal_RolledBackDecisionLeavesNoTotal(t *testing.T) {
	t.Parallel()

	env := newRepoEnv(t)

	ctx := context.Background()
	tx, err := env.pool.Begin(ctx)
	require.NoError(t, err)

	require.NoError(t, env.repo.Save(ctx, tx, approved("acc-undone", 1500, "BRL", noon)))
	require.NoError(t, tx.Rollback(ctx))

	assert.Zero(t, env.dailyTotal(t, "acc-undone", "BRL", time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)))
}

func TestDecisionRepository_CountApproved(t *testing.T) {
	t.Parallel()

	env := newRepoEnv(t)

	window := 10 * time.Minute
	after, before := noon.Add(-window), noon.Add(window)
	midnight := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name      string
		decisions []*entity.Decision
		accountID string
		after     time.Time
		before    time.Time
		want      int
	}{
		{
			name:      "an account that sent nothing",
			accountID: "acc-quiet",
			after:     after,
			before:    before,
			want:      0,
		},
		{
			name: "both ends of the period are left out",
			decisions: []*entity.Decision{
				approved("acc-ends", 100, "BRL", after),                       // on the start: out
				approved("acc-ends", 100, "BRL", after.Add(time.Microsecond)), // just inside
				approved("acc-ends", 100, "BRL", noon),                        // in the middle
				approved("acc-ends", 100, "BRL", before.Add(-time.Microsecond)),
				approved("acc-ends", 100, "BRL", before), // on the end: out
				approved("acc-ends", 100, "BRL", before.Add(time.Hour)),
				approved("acc-ends", 100, "BRL", after.Add(-time.Hour)),
			},
			accountID: "acc-ends",
			after:     after,
			before:    before,
			want:      3,
		},
		{
			name: "rejected transfers are not counted",
			decisions: []*entity.Decision{
				approved("acc-mixed", 100, "BRL", noon),
				rejected("acc-mixed", 100, "BRL", noon.Add(time.Second), entity.RuleVelocity),
				rejected("acc-mixed", 100, "BRL", noon.Add(2*time.Second), entity.RuleDailyLimit),
			},
			accountID: "acc-mixed",
			after:     after,
			before:    before,
			want:      1,
		},
		{
			name: "transfers of every currency are counted",
			decisions: []*entity.Decision{
				approved("acc-currencies", 100, "BRL", noon),
				approved("acc-currencies", 100, "USD", noon.Add(time.Second)),
			},
			accountID: "acc-currencies",
			after:     after,
			before:    before,
			want:      2,
		},
		{
			name: "the transfers of another account are not counted",
			decisions: []*entity.Decision{
				approved("acc-one", 100, "BRL", noon),
				approved("acc-two", 100, "BRL", noon),
				approved("acc-two", 100, "BRL", noon.Add(time.Second)),
			},
			accountID: "acc-one",
			after:     after,
			before:    before,
			want:      1,
		},
		{
			name: "the period crosses midnight",
			decisions: []*entity.Decision{
				approved("acc-midnight", 100, "BRL", midnight.Add(-time.Minute)),
				approved("acc-midnight", 100, "BRL", midnight.Add(time.Minute)),
			},
			accountID: "acc-midnight",
			after:     midnight.Add(-window),
			before:    midnight.Add(window),
			want:      2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for _, decision := range tt.decisions {
				env.save(t, decision)
			}

			assert.Equal(t, tt.want, env.countApproved(t, tt.accountID, tt.after, tt.before))
		})
	}
}

// Each case has a database of its own, so the only transactions that can be waiting for an account
// are the ones the case started.
func TestDecisionRepository_LockAccount(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("a second transaction waits until the first one ends", func(t *testing.T) {
		t.Parallel()

		env := newRepoEnv(t)

		first, err := env.pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = first.Rollback(ctx) }()

		require.NoError(t, env.repo.LockAccount(ctx, first, "acc-held"))

		locked := make(chan error, 1)

		go func() {
			second, err := env.pool.Begin(ctx)
			if err != nil {
				locked <- err
				return
			}
			defer func() { _ = second.Rollback(ctx) }()

			locked <- env.repo.LockAccount(ctx, second, "acc-held")
		}()

		require.Eventually(t, func() bool { return env.waiting(t) == 1 }, 30*time.Second, 10*time.Millisecond,
			"The second transaction should be waiting for the account")

		select {
		case err := <-locked:
			t.Fatalf("The second transaction got the account while the first one held it (err: %v)", err)
		default:
		}

		require.NoError(t, first.Commit(ctx))

		select {
		case err := <-locked:
			require.NoError(t, err)
		case <-time.After(30 * time.Second):
			t.Fatal("The second transaction never got the account")
		}
	})

	t.Run("a rollback also lets go of the account", func(t *testing.T) {
		t.Parallel()

		env := newRepoEnv(t)

		first, err := env.pool.Begin(ctx)
		require.NoError(t, err)
		require.NoError(t, env.repo.LockAccount(ctx, first, "acc-rolled-back"))
		require.NoError(t, first.Rollback(ctx))

		env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
			require.NoError(t, env.repo.LockAccount(ctx, tx, "acc-rolled-back"))
		})
	})

	t.Run("another account is not held", func(t *testing.T) {
		t.Parallel()

		env := newRepoEnv(t)

		first, err := env.pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = first.Rollback(ctx) }()

		require.NoError(t, env.repo.LockAccount(ctx, first, "acc-a"))

		// It would wait forever if the accounts shared a lock, so it is given a deadline
		limited, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		second, err := env.pool.Begin(limited)
		require.NoError(t, err)
		defer func() { _ = second.Rollback(ctx) }()

		require.NoError(t, env.repo.LockAccount(limited, second, "acc-b"))
		assert.Zero(t, env.waiting(t))
	})

	t.Run("the same transaction may ask for its account again", func(t *testing.T) {
		t.Parallel()

		env := newRepoEnv(t)

		env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
			require.NoError(t, env.repo.LockAccount(ctx, tx, "acc-twice"))
			require.NoError(t, env.repo.LockAccount(ctx, tx, "acc-twice"))
		})
	})
}
