package service_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/database"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
	"github.com/guttosm/x-wallet/services/ledger-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A stampede is given up when it stops moving, not when it takes long: a machine that is busy
// with other test binaries, or a database that shares its memory with them, makes every
// transaction slow, and that says nothing about the locks. PostgreSQL breaks a deadlock after a
// second, so what ends here is a lock that nobody releases: no job ends a transaction any more,
// the queries are cancelled and the test fails instead of hanging the run.
const (
	// stampedeStall is how long a stampede may go without any of its jobs ending a transaction.
	stampedeStall = 60 * time.Second

	// stampedeWatch is how often a stampede is looked at. The stall is counted in looks that saw
	// no transaction end, not in time on the clock, so a test process that was itself stopped
	// for a while does not take its own pause for a lock.
	stampedeWatch = time.Second
)

// stampedeConnections is how many connections the stampedes of this test binary hold open at
// the same time, all together. Every job has a connection of its own, the tests run in
// parallel, and the PostgreSQL they talk to is shared with every other test binary of the run:
// without a bound the stampedes alone would keep hundreds of backends alive at once.
const stampedeConnections = 96

var (
	// stampedeBudget holds a token for every connection a stampede has open.
	stampedeBudget = make(chan struct{}, stampedeConnections)

	// stampedeQueue lets one test at a time take its tokens, so two tests never each hold a
	// part of what both need.
	stampedeQueue sync.Mutex
)

// reserveConnections waits until the stampedes of the other tests leave room for the
// connections of this one, and gives them back when the test ends.
func reserveConnections(t *testing.T, connections int32) {
	t.Helper()

	require.LessOrEqual(t, int(connections), stampedeConnections, "A stampede fits in the connections the stampedes share")

	stampedeQueue.Lock()

	for range connections {
		stampedeBudget <- struct{}{}
	}

	stampedeQueue.Unlock()

	// Registered before the pool is, so it runs after the pool was closed
	t.Cleanup(func() {
		for range connections {
			<-stampedeBudget
		}
	})
}

// deadlockDetected is the SQLSTATE PostgreSQL ends a transaction with to break a deadlock.
const deadlockDetected = "40P01"

// The prefixes of the row locks a lockRecorder notes, followed by the id of the row.
const (
	transferLock = "transfer:"
	accountLock  = "account:"
)

// lockRecorder is the repository of the service, noting every row lock a transaction asks for,
// in the order it asks. The lock order is what decides whether two transactions can deadlock,
// so the tests read it from here instead of trusting a comment.
type lockRecorder struct {
	service.LedgerRepository

	mu    sync.Mutex
	locks map[pgx.Tx][]string
}

// FindTransferForUpdate notes the lock of the transfer row, and takes it.
func (r *lockRecorder) FindTransferForUpdate(ctx context.Context, tx pgx.Tx, transferID string) (*entity.Transfer, error) {
	r.note(tx, transferLock+transferID)

	return r.LedgerRepository.FindTransferForUpdate(ctx, tx, transferID)
}

// FindAccountForUpdate notes the lock of the account row, and takes it.
func (r *lockRecorder) FindAccountForUpdate(ctx context.Context, tx pgx.Tx, accountID string) (*entity.Account, error) {
	r.note(tx, accountLock+accountID)

	return r.LedgerRepository.FindAccountForUpdate(ctx, tx, accountID)
}

func (r *lockRecorder) note(tx pgx.Tx, lock string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.locks[tx] = append(r.locks[tx], lock)
}

// locksOf returns the row locks a transaction asked for, in order.
func (r *lockRecorder) locksOf(tx pgx.Tx) []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.locks[tx])
}

// assertOneAccountPerTransaction checks the discipline that makes a deadlock between account
// rows impossible: every transaction locked its transfer first, and then one account at most.
// A transaction that holds one account never waits for another while holding it, so there is
// no cycle to close, whatever the direction of the transfers.
func (r *lockRecorder) assertOneAccountPerTransaction(t *testing.T) {
	t.Helper()

	r.mu.Lock()
	defer r.mu.Unlock()

	require.NotEmpty(t, r.locks, "The steps took their locks through the recorder")

	for _, locks := range r.locks {
		disciplined := len(locks) <= 2 && strings.HasPrefix(locks[0], transferLock) &&
			(len(locks) == 1 || strings.HasPrefix(locks[1], accountLock))

		assert.True(t, disciplined,
			"A step locks its transfer and then one account at most, but one locked %v: a step that needs two accounts must lock them in ascending account id order (ADR-0012)", locks)
	}
}

// newConcurrencyEnv starts one database for a test, with a pool wide enough for every job of
// a stampede to hold a connection at the same time. The default pool has a connection per CPU:
// with it the transactions would queue in the pool, and never meet in the database.
//
// The connections are opened before the test starts, so the jobs released together reach the
// database together. They come out of the budget the stampedes share (stampedeConnections), so
// a test may wait here for another one to end. The service takes its locks through the recorder
// that is returned.
func newConcurrencyEnv(t *testing.T, connections int32) (*ledgerEnv, *lockRecorder) {
	t.Helper()

	reserveConnections(t, connections)

	ctx := context.Background()

	config, err := pgxpool.ParseConfig(testutil.NewPostgresURL(t))
	require.NoError(t, err)

	config.MaxConns = connections

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	require.NoError(t, database.MigrateContext(ctx, pool, migrations.FS), "Failed to apply migrations")

	warm := make([]*pgxpool.Conn, 0, connections)

	defer func() {
		for _, conn := range warm {
			conn.Release()
		}
	}()

	for range connections {
		conn, err := pool.Acquire(ctx)
		require.NoError(t, err, "Failed to open the connections of the stampede")

		warm = append(warm, conn)
	}

	repo := postgres.NewLedgerRepository()
	recorder := &lockRecorder{LedgerRepository: repo, locks: make(map[pgx.Tx][]string)}

	return &ledgerEnv{pool: pool, repo: repo, svc: service.NewLedgerService(recorder)}, recorder
}

// within runs fn in a transaction of its own, under the context of a stampede, and commits it
// unless fn fails. It asserts nothing, so the goroutine of a job may call it. A transaction
// that ended, either way, is what tells the stampede that it is still moving.
func (e *ledgerEnv) within(ctx context.Context, fn func(tx pgx.Tx) error) error {
	defer e.ended.Add(1)

	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	if err := fn(tx); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// applyWithin is apply under the context of a stampede.
func (e *ledgerEnv) applyWithin(ctx context.Context, envelope *events.Envelope) error {
	return e.within(ctx, func(tx pgx.Tx) error { return e.svc.ApplyEvent(ctx, tx, envelope) })
}

// answer reads the newest event of a type the service stored about a transfer, as the relay
// would publish it, or nil when there is none. Unlike published it asserts nothing, so the
// goroutine of a job may call it to carry on with the choreography.
func (e *ledgerEnv) answer(ctx context.Context, transferID, eventType string) (*events.Envelope, error) {
	var payload []byte

	err := e.pool.QueryRow(ctx,
		"SELECT payload FROM outbox WHERE aggregate_id = $1 AND event_type = $2 ORDER BY created_at DESC, id DESC LIMIT 1",
		transferID, eventType).Scan(&payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	return events.Parse(payload)
}

// lowestBalance returns the lowest balance an account ever had, or zero if it never went below
// that. Every step that posts to an account in these tests holds its row lock while it does,
// so the ids of the postings of the account are in the order the steps ran, and the running sum
// over them is the history of the balance: a debit that overdrew the account shows here even if
// a later credit covered it.
func (e *ledgerEnv) lowestBalance(t *testing.T, accountID string) int64 {
	t.Helper()

	const query = `
SELECT COALESCE(MIN(running), 0)::BIGINT
FROM (
    SELECT SUM(CASE side WHEN 'CREDIT' THEN amount ELSE -amount END) OVER (ORDER BY id) AS running
    FROM postings
    WHERE account_id = $1
) history`

	var lowest int64
	require.NoError(t, e.pool.QueryRow(context.Background(), query, accountID).Scan(&lowest))

	return lowest
}

// assertBooksBalance checks the invariant of the whole ledger: in every currency the debits
// equal the credits, so no step created or destroyed money (ADR-0012).
func (e *ledgerEnv) assertBooksBalance(t *testing.T) {
	t.Helper()

	rows, err := e.pool.Query(context.Background(),
		"SELECT currency, SUM(CASE side WHEN 'CREDIT' THEN amount ELSE -amount END)::BIGINT FROM postings GROUP BY currency")
	require.NoError(t, err)
	defer rows.Close()

	currencies := 0

	for rows.Next() {
		var (
			currency string
			sum      int64
		)

		require.NoError(t, rows.Scan(&currency, &sum))
		assert.Zero(t, sum, "The postings in %s sum to zero", currency)

		currencies++
	}

	require.NoError(t, rows.Err())
	assert.Positive(t, currencies, "The books have postings to check")
}

// stampede runs every job in a goroutine of its own and releases them together, once all of
// them are waiting, so they contend for the same rows instead of running one after the other.
// It returns what each job returned, in the order of the jobs.
//
// The jobs run their transactions with within, which is how the stampede sees them move. One
// that stops moving for stampedeStall is cancelled, and the test fails.
func (e *ledgerEnv) stampede(t *testing.T, jobs []func(ctx context.Context) error) []error {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		ready, done sync.WaitGroup
		start       = make(chan struct{})
		errs        = make([]error, len(jobs))
		returned    atomic.Int32
	)

	for i, job := range jobs {
		ready.Add(1)

		done.Go(func() {
			defer returned.Add(1)

			ready.Done()
			<-start

			errs[i] = job(ctx)
		})
	}

	ready.Wait()

	// The watch ends with the jobs, and tells how many of them a stall left waiting
	ended := make(chan struct{})
	waiting := make(chan int, 1)

	go func() {
		defer close(waiting)

		if e.stalled(ended) {
			waiting <- len(jobs) - int(returned.Load())

			cancel()
		}
	}()

	close(start)
	done.Wait()
	close(ended)

	if left, stalled := <-waiting; stalled {
		require.FailNowf(t, "The stampede stopped moving",
			"No job ended a transaction in %s, with %d of %d still running: a job waited for a lock that was never released. The jobs returned %v",
			stampedeStall, left, len(jobs), errs)
	}

	return errs
}

// stalled watches the transactions of a stampede until the stampede ends, and reports whether
// it stopped moving first: stampedeStall went by and no transaction ended.
func (e *ledgerEnv) stalled(ended <-chan struct{}) bool {
	ticker := time.NewTicker(stampedeWatch)
	defer ticker.Stop()

	seen := e.ended.Load()
	idle := time.Duration(0)

	for {
		select {
		case <-ended:
			return false
		case <-ticker.C:
		}

		if now := e.ended.Load(); now != seen {
			seen, idle = now, 0
			continue
		}

		if idle += stampedeWatch; idle >= stampedeStall {
			return true
		}
	}
}

// requireNoFailure fails the test if a job of a stampede failed, and calls a deadlock by its
// name: PostgreSQL breaks one by ending a transaction with SQLSTATE 40P01.
func requireNoFailure(t *testing.T, errs []error) {
	t.Helper()

	for i, err := range errs {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			require.NotEqual(t, deadlockDetected, pgErr.Code, "Job %d was ended to break a deadlock: %v", i, err)
		}

		require.NoError(t, err, "Job %d failed", i)
	}
}

// newAccountID names an account no other case uses, for the cases that share a database.
func newAccountID() string {
	return "acc-" + uuid.NewString()[:8]
}

// Concurrent debits of one account are serialised by its row lock: every balance is checked
// against the postings of the debits that won before it, so the money is spent exactly as far
// as it goes and the account never goes negative (ADR-0012).
func TestApplyEvent_ConcurrentDebitsNeverOverdraw(t *testing.T) {
	t.Parallel()

	const amount = 700

	tests := []struct {
		name      string
		transfers int32
		funds     int64
	}{
		{"funds that cover some of the transfers", 40, 13*amount + 300},
		{"funds that cover every transfer, to the cent", 30, 30 * amount},
		{"funds that cover none of the transfers", 30, amount - 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env, recorder := newConcurrencyEnv(t, tt.transfers)
			env.createAccount(t, "acc-busy", entity.AccountCustomer, "BRL", entity.AccountActive)
			env.deposit(t, "acc-busy", tt.funds, "BRL")

			causes := make([]*events.Envelope, 0, tt.transfers)
			jobs := make([]func(ctx context.Context) error, 0, tt.transfers)

			for range tt.transfers {
				request := requested(t, "acc-busy", "acc-002", amount, "BRL")
				require.NoError(t, env.record(request))

				cause := approved(t, request)
				causes = append(causes, cause)
				jobs = append(jobs, func(ctx context.Context) error { return env.applyWithin(ctx, cause) })
			}

			requireNoFailure(t, env.stampede(t, jobs))

			var debits, refusals int64

			for _, cause := range causes {
				types := env.announcedTypes(t, cause.AggregateID)
				require.Len(t, types, 1, "Each saga got exactly one answer")

				switch types[0] {
				case "AccountDebited":
					debits++

					assert.Equal(t, 1, env.entryCount(t, cause.AggregateID), "A debit is one entry")
				case "InsufficientFunds":
					refusals++

					assert.Zero(t, env.entryCount(t, cause.AggregateID), "A refusal writes no entry")
				default:
					assert.Failf(t, "Unexpected answer", "The debit of saga %s was answered with %s", cause.AggregateID, types[0])
				}
			}

			covered := min(int64(tt.transfers), tt.funds/amount)

			assert.Equal(t, covered, debits, "Exactly the debits the funds cover went through")
			assert.Equal(t, int64(tt.transfers)-covered, refusals, "And every other one was refused")
			assert.Equal(t, tt.funds-covered*amount, env.balance(t, "acc-busy"), "The account paid for the debits, and no more")
			assert.GreaterOrEqual(t, env.lowestBalance(t, "acc-busy"), int64(0), "Never negative, at any point of its history")
			assert.Equal(t, covered*amount, env.balance(t, "transit:BRL"), "What left the account waits in transit, to the cent")

			env.assertBooksBalance(t)
			recorder.assertOneAccountPerTransaction(t)
		})
	}
}

// The first debits in a currency all find its transit account missing, and all try to open it
// at once. One of them does; the others wait for it and post to the account it opened. None
// fails: accounts has two unique indexes, and an INSERT that names only one of them as the
// conflict it tolerates is ended by the other when two of them race.
func TestApplyEvent_ConcurrentFirstDebitsOpenTheTransitAccountOnce(t *testing.T) {
	t.Parallel()

	const (
		sources = 30
		amount  = 700
	)

	env, recorder := newConcurrencyEnv(t, sources)

	causes := make([]*events.Envelope, 0, sources)
	jobs := make([]func(ctx context.Context) error, 0, sources)

	for range sources {
		// Each debit has a source of its own, so nothing but the transit account is shared
		source := newAccountID()
		env.deposit(t, source, amount, "BRL")

		request := requested(t, source, newAccountID(), amount, "BRL")
		require.NoError(t, env.record(request))

		cause := approved(t, request)
		causes = append(causes, cause)
		jobs = append(jobs, func(ctx context.Context) error { return env.applyWithin(ctx, cause) })
	}

	requireNoFailure(t, env.stampede(t, jobs))

	for _, cause := range causes {
		assert.Equal(t, []string{"AccountDebited"}, env.announcedTypes(t, cause.AggregateID), "Every debit went through")
	}

	assert.EqualValues(t, sources*amount, env.balance(t, "transit:BRL"), "Every debit waits in the one transit account")

	env.assertBooksBalance(t)
	recorder.assertOneAccountPerTransaction(t)
}

// EnsureAccount is how a debit opens the transit account of its currency, so many transactions
// call it at once for an account none of them finds. The account is opened once, and no caller
// fails. This is the race of the test above without the rest of the debit around it, run on
// one account after another: the callers wait for the one that got there first, so they reach
// the next account together again.
func TestEnsureAccount_ConcurrentTransactionsOpenTheAccountOnce(t *testing.T) {
	t.Parallel()

	const (
		transactions = 30
		currencies   = 25
	)

	env, _ := newConcurrencyEnv(t, transactions)

	// The transit accounts of currencies nobody posted in yet: QAA, QAB, and so on
	transits := make([]*entity.Account, 0, currencies)

	for i := range currencies {
		transit, err := entity.NewTransitAccount("QA"+string(rune('A'+i)), noon)
		require.NoError(t, err)

		transits = append(transits, transit)
	}

	jobs := make([]func(ctx context.Context) error, 0, transactions)

	for range transactions {
		jobs = append(jobs, func(ctx context.Context) error {
			for _, transit := range transits {
				err := env.within(ctx, func(tx pgx.Tx) error {
					_, err := env.repo.EnsureAccount(ctx, tx, transit)
					return err
				})
				if err != nil {
					return err
				}
			}

			return nil
		})
	}

	requireNoFailure(t, env.stampede(t, jobs))

	var opened int
	require.NoError(t, env.pool.QueryRow(context.Background(), "SELECT count(*) FROM accounts").Scan(&opened))
	assert.Equal(t, currencies, opened, "Each account was opened, once")
}

// route is a number of transfers of one amount from an account to another.
type route struct {
	source      string
	destination string
	amount      int64
	transfers   int
}

// Transfers in opposite directions are where the order of the locks matters: if a step held
// one account while waiting for the other, A→B and B→A would wait for each other forever. No
// step does. The debit locks the source, the credit locks the destination, each in a
// transaction of its own, so whole sagas running against each other end without a deadlock
// and with every cent where the arithmetic says.
func TestApplyEvent_OppositeTransfersNeverDeadlock(t *testing.T) {
	t.Parallel()

	// The most sagas a case runs at once
	const connections = 48

	tests := []struct {
		name           string
		funds          map[string]int64
		routes         []route
		wantEveryDebit bool
	}{
		{
			name:           "two accounts that can pay every transfer",
			funds:          map[string]int64{"acc-a": 20 * 700, "acc-b": 20 * 300},
			routes:         []route{{"acc-a", "acc-b", 700, 20}, {"acc-b", "acc-a", 300, 20}},
			wantEveryDebit: true,
		},
		{
			name:   "two accounts that can pay only some of them",
			funds:  map[string]int64{"acc-a": 5*700 + 100, "acc-b": 3*300 + 50},
			routes: []route{{"acc-a", "acc-b", 700, 20}, {"acc-b", "acc-a", 300, 20}},
		},
		{
			name:  "a ring of three accounts, both ways round",
			funds: map[string]int64{"acc-a": 16 * 500, "acc-b": 16 * 500, "acc-c": 16 * 500},
			routes: []route{
				{"acc-a", "acc-b", 500, 8},
				{"acc-b", "acc-c", 500, 8},
				{"acc-c", "acc-a", 500, 8},
				{"acc-b", "acc-a", 500, 8},
				{"acc-c", "acc-b", 500, 8},
				{"acc-a", "acc-c", 500, 8},
			},
			wantEveryDebit: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// A saga of the test: the transfer, and the route it takes
			type saga struct {
				route
				transferID string
			}

			var (
				sagas []saga
				jobs  []func(ctx context.Context) error
			)

			// One connection per saga: each job runs its steps one after the other
			env, recorder := newConcurrencyEnv(t, connections)

			for account, funds := range tt.funds {
				env.createAccount(t, account, entity.AccountCustomer, "BRL", entity.AccountActive)
				env.deposit(t, account, funds, "BRL")
			}

			for _, r := range tt.routes {
				for range r.transfers {
					request := requested(t, r.source, r.destination, r.amount, "BRL")
					require.NoError(t, env.record(request))

					cause := approved(t, request)
					transferID := request.AggregateID

					sagas = append(sagas, saga{route: r, transferID: transferID})

					// The whole saga, as the consumer walks it: the debit, and then the credit
					// its AccountDebited asks for. A refused debit ends the saga.
					jobs = append(jobs, func(ctx context.Context) error {
						if err := env.applyWithin(ctx, cause); err != nil {
							return err
						}

						accountDebited, err := env.answer(ctx, transferID, "AccountDebited")
						if err != nil || accountDebited == nil {
							return err
						}

						return env.applyWithin(ctx, accountDebited)
					})
				}
			}

			require.LessOrEqual(t, len(jobs), connections, "Every saga has a connection of its own")

			requireNoFailure(t, env.stampede(t, jobs))

			// What the arithmetic says: each account has what it was funded with, less what
			// its completed transfers took, plus what they brought
			want := maps.Clone(tt.funds)
			refusals := 0

			for _, s := range sagas {
				types := env.announcedTypes(t, s.transferID)

				switch {
				case slices.Equal(types, []string{"AccountDebited", "AccountCredited"}):
					want[s.source] -= s.amount
					want[s.destination] += s.amount

					assert.Equal(t, 2, env.entryCount(t, s.transferID), "A completed transfer is a debit and a credit")
				case slices.Equal(types, []string{"InsufficientFunds"}):
					refusals++

					assert.Zero(t, env.entryCount(t, s.transferID), "A refusal writes no entry")
				default:
					assert.Failf(t, "Unexpected answers", "Saga %s from %s to %s was answered with %v",
						s.transferID, s.source, s.destination, types)
				}
			}

			if tt.wantEveryDebit {
				assert.Zero(t, refusals, "The accounts could pay every transfer")
			}

			for account, balance := range want {
				assert.Equal(t, balance, env.balance(t, account), "The balance of %s", account)
				assert.GreaterOrEqual(t, env.lowestBalance(t, account), int64(0),
					"%s was never negative, at any point of its history", account)
			}

			assert.Zero(t, env.balance(t, "transit:BRL"), "Every saga ended, so nothing waits in transit")

			env.assertBooksBalance(t)
			recorder.assertOneAccountPerTransaction(t)
		})
	}
}

// arrangedStep is a step of the saga about to be carried out: what comes before it happened.
type arrangedStep struct {
	cause       *events.Envelope // The event that asks for the step
	wantLocks   []string         // The row locks the step takes, in order
	account     string           // The account the step moves money to or from
	wantBalance int64            // Its balance once the step ran, exactly once
}

// sagaStep is a case of the tests that look at one step of the saga at a time.
type sagaStep struct {
	name          string
	step          string
	arrange       func(t *testing.T, env *ledgerEnv) arrangedStep
	wantEntries   int
	wantAnnounced []string
}

// sagaSteps returns the three steps of the saga, each with what it takes to get to it.
func sagaSteps() []sagaStep {
	return []sagaStep{
		{
			name: "the debit, asked for by FraudApproved",
			step: entity.StepDebit,
			arrange: func(t *testing.T, env *ledgerEnv) arrangedStep {
				t.Helper()

				// Money for five debits, so one that ran twice would show in the balance
				source := newAccountID()
				env.createAccount(t, source, entity.AccountCustomer, "BRL", entity.AccountActive)
				env.deposit(t, source, 5*1500, "BRL")

				request := requested(t, source, newAccountID(), 1500, "BRL")
				require.NoError(t, env.record(request))

				return arrangedStep{
					cause:       approved(t, request),
					wantLocks:   []string{transferLock + request.AggregateID, accountLock + source},
					account:     source,
					wantBalance: 4 * 1500,
				}
			},
			wantEntries:   1,
			wantAnnounced: []string{"AccountDebited"},
		},
		{
			name: "the credit, asked for by AccountDebited",
			step: entity.StepCredit,
			arrange: func(t *testing.T, env *ledgerEnv) arrangedStep {
				t.Helper()

				destination := newAccountID()
				env.createAccount(t, destination, entity.AccountCustomer, "BRL", entity.AccountActive)

				_, accountDebited := env.debited(t, newAccountID(), destination, 1500)

				return arrangedStep{
					cause:       accountDebited,
					wantLocks:   []string{transferLock + accountDebited.AggregateID, accountLock + destination},
					account:     destination,
					wantBalance: 1500,
				}
			},
			wantEntries:   2,
			wantAnnounced: []string{"AccountDebited", "AccountCredited"},
		},
		{
			name: "the reversal, asked for by CreditFailed",
			step: entity.StepReversal,
			arrange: func(t *testing.T, env *ledgerEnv) arrangedStep {
				t.Helper()

				// The destination does not exist, so the credit fails
				source := newAccountID()
				_, accountDebited := env.debited(t, source, newAccountID(), 1500)
				require.NoError(t, env.apply(accountDebited))

				return arrangedStep{
					cause:       env.published(t, accountDebited, accountDebited.AggregateID, "CreditFailed"),
					wantLocks:   []string{transferLock + accountDebited.AggregateID},
					account:     source,
					wantBalance: 1500,
				}
			},
			wantEntries:   2,
			wantAnnounced: []string{"AccountDebited", "CreditFailed", "DebitReversed"},
		},
	}
}

// The same step delivered many times at once is carried out once. The lock of the transfer row
// lets one delivery through at a time, and every one after the first finds the entry written:
// no second entry, no second event, and no delivery fails on the UNIQUE (saga_id, step) that
// backs the check up.
func TestApplyEvent_ConcurrentRedeliveryWritesOnce(t *testing.T) {
	t.Parallel()

	const deliveries = 24

	for _, tt := range sagaSteps() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env, _ := newConcurrencyEnv(t, deliveries)

			arranged := tt.arrange(t, env)
			transferID := arranged.cause.AggregateID

			jobs := make([]func(ctx context.Context) error, 0, deliveries)

			for i := range deliveries {
				// Half are the very event, as the broker redelivers it to another replica. Half come
				// under another event id, as a replay by hand would: the inbox cannot catch those.
				delivery := arranged.cause
				if i%2 == 1 {
					delivery = again(arranged.cause)
				}

				jobs = append(jobs, func(ctx context.Context) error { return env.applyWithin(ctx, delivery) })
			}

			requireNoFailure(t, env.stampede(t, jobs))

			require.NotNil(t, env.entryOf(t, transferID, tt.step), "The step wrote its entry")
			assert.Equal(t, tt.wantEntries, env.entryCount(t, transferID), "And wrote it once")
			assert.Equal(t, tt.wantAnnounced, env.announcedTypes(t, transferID), "The step was announced once")
			assert.Equal(t, arranged.wantBalance, env.balance(t, arranged.account), "The money moved once")

			env.assertBooksBalance(t)
		})
	}
}

// ADR-0012 asks for account locks in ascending account id order when a step takes more than
// one. No step does: each locks its transfer, and then the one account whose state it has to
// read, so there is no order between accounts to get wrong. This pins that down. A step that
// comes to need a second account fails here, and has to lock both in ascending id order.
func TestApplyEvent_EveryStepLocksItsTransferThenOneAccountAtMost(t *testing.T) {
	t.Parallel()

	env, recorder := newConcurrencyEnv(t, 8)

	for _, tt := range sagaSteps() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			arranged := tt.arrange(t, env)

			ctx := context.Background()

			tx, err := env.pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()

			require.NoError(t, env.svc.ApplyEvent(ctx, tx, arranged.cause))
			require.NoError(t, tx.Commit(ctx))

			assert.Equal(t, arranged.wantLocks, recorder.locksOf(tx))
			assert.Equal(t, tt.wantAnnounced, env.announcedTypes(t, arranged.cause.AggregateID), "The step was carried out")
		})
	}
}
