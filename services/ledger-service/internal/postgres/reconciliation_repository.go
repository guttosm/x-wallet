package postgres

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// recountEvery is how often the whole ledger is added up again. Between recounts a pass only reads
// the postings written since the last one.
const recountEvery = 24 * time.Hour

// Where the ledger ends in the snapshot of the pass, the oldest transaction still running, and an
// id newer than every transaction that started before now.
const selectMark = `
SELECT COALESCE((SELECT max(id) FROM postings), 0),
       pg_snapshot_xmin(pg_current_snapshot())::TEXT::BIGINT,
       pg_current_xact_id()::TEXT::BIGINT`

// Check 1, the global sum: the credits minus the debits of every posting, per currency. Every
// entry is balanced, so anything but zero is money that was created or destroyed.
const selectPostingSums = `
SELECT currency, SUM(CASE side WHEN 'CREDIT' THEN amount ELSE -amount END)::BIGINT
FROM postings
WHERE id > $1 AND id <= $2
GROUP BY currency`

// Check 2, the transit accounts: what the same postings moved through each one.
const selectTransitSums = `
SELECT currency, SUM(CASE side WHEN 'CREDIT' THEN amount ELSE -amount END)::BIGINT
FROM postings
WHERE account_id = ANY($1) AND id > $2 AND id <= $3
GROUP BY currency`

// The sagas that may be in flight: the ones debited in a range of postings, and the ones that
// were in flight at the end of the range before it.
const candidateSagas = `
candidates AS (
    SELECT d.id, d.saga_id, d.created_at
    FROM postings AS p
    JOIN journal_entries AS d ON d.id = p.entry_id AND d.step = $2
    WHERE p.account_id = ANY($1) AND p.id > $4 AND p.id <= $5
    UNION
    SELECT d.id, d.saga_id, d.created_at
    FROM journal_entries AS d
    WHERE d.saga_id = ANY($6::TEXT[]::UUID[]) AND d.step = $2
), open_sagas AS (
    SELECT d.id, d.saga_id, d.created_at
    FROM candidates AS d
    WHERE NOT EXISTS (
        SELECT 1
        FROM journal_entries AS closing
        WHERE closing.saga_id = d.saga_id
          AND closing.step = ANY($3)
    )
)`

const selectOpenSagas = `WITH ` + candidateSagas + `
SELECT saga_id::TEXT FROM open_sagas`

// Checks 2 and 3, the sagas in flight: the ones whose DEBIT entry put money into a transit
// account and that have neither a CREDIT nor a REVERSAL entry to take it out. Their amounts are
// what the transit balance must be; the ones debited before $7 are stuck.
const selectInFlightSagas = `WITH ` + candidateSagas + `, in_flight AS (
    SELECT d.saga_id, d.created_at, p.currency,
           SUM(CASE p.side WHEN 'CREDIT' THEN p.amount ELSE -p.amount END) AS amount
    FROM open_sagas AS d
    JOIN postings AS p ON p.entry_id = d.id AND p.account_id = ANY($1)
    GROUP BY d.saga_id, d.created_at, p.currency
)
SELECT currency,
       count(*),
       SUM(amount)::BIGINT,
       count(*) FILTER (WHERE created_at < $7),
       COALESCE(SUM(amount) FILTER (WHERE created_at < $7), 0)::BIGINT,
       min(created_at) FILTER (WHERE created_at < $7),
       (array_agg(saga_id::TEXT ORDER BY created_at, saga_id) FILTER (WHERE created_at < $7))[1:$8]
FROM in_flight
GROUP BY currency`

// Check 4, the balances kept on customer accounts, against the sums of their postings.
const selectBalanceDrift = `
SELECT a.currency, SUM(abs(a.balance - b.balance))::BIGINT, count(*)
FROM accounts AS a
JOIN account_balances AS b ON b.account_id = a.id
WHERE a.type = 'CUSTOMER' AND a.balance <> b.balance
GROUP BY a.currency`

// totals is what the ledger adds up to at a posting.
type totals struct {
	// The last posting that was added up.
	postingID int64
	// The sum of the postings of each currency.
	postings map[string]int64
	// The sum of the ones of its transit account.
	transit map[string]int64
	// The sagas in flight.
	inFlight []string
}

// mark is a posting whose predecessors may not all be visible yet.
//
// Postings get their id when they are written and appear when their transaction commits, so a lower
// id can appear after a higher one. The mark is settled once every transaction that was running
// when it was made has ended: from then on, nothing can appear at or before it.
type mark struct {
	postingID   int64
	transaction int64
}

// drift is how far the cached balances of a currency are off.
type drift struct {
	amount   int64
	accounts int64
}

// ReconciliationRepository reads the books of the ledger from PostgreSQL.
//
// It remembers what the settled part of the ledger adds up to, so a pass costs as much as what was
// written since the last one and not as much as the whole history. The ledger is append-only, which
// is what makes the settled part safe to remember. Nothing is stored: a service that starts counts
// from the first posting, and every recountEvery it does so again.
type ReconciliationRepository struct {
	// The connection pool of the service database.
	pool *pgxpool.Pool

	// mu makes the passes run one at a time and guards everything below.
	mu          sync.Mutex
	settled     totals
	next        mark
	drifts      map[string]drift
	recountedAt time.Time
}

// NewReconciliationRepository creates a new instance of ReconciliationRepository.
func NewReconciliationRepository(pool *pgxpool.Pool) *ReconciliationRepository {
	return &ReconciliationRepository{pool: pool}
}

// ReadBooks reads, for each currency, the numbers a reconciliation compares.
//
//   - The queries run in one REPEATABLE READ, READ ONLY transaction, so they see the same
//     snapshot: a saga that commits its credit between two of them cannot make the transit balance
//     and the sagas in flight disagree. Such a transaction takes no row lock and never fails to
//     serialize, so the sagas are not slowed down by it.
//   - Only the postings after the settled part of the ledger are read. The first pass reads them all.
//   - The cached balances are compared on a recount, which reads the whole ledger anyway, and on
//     every pass while any of them is wrong.
//   - The transit accounts and the steps are named by the entities, not by the queries.
//   - stuckBefore: a saga in flight that was debited before this moment counts as stuck. The zero
//     time counts none.
//
// It returns the books of each currency that has postings, ordered by currency. Empty for a ledger
// with no postings.
func (r *ReconciliationRepository) ReadBooks(ctx context.Context, stuckBefore time.Time) ([]entity.CurrencyBooks, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("failed to open the reconciliation snapshot: %w", err)
	}
	// Nothing is written, so the snapshot is simply let go
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	var (
		end           mark
		oldestRunning int64
	)

	if err := tx.QueryRow(ctx, selectMark).Scan(&end.postingID, &oldestRunning, &end.transaction); err != nil {
		return nil, fmt.Errorf("failed to find where the ledger ends: %w", err)
	}

	settled, next, recountedAt := r.settled, r.next, r.recountedAt

	recount := recountedAt.IsZero() || time.Since(recountedAt) >= recountEvery
	if recount {
		settled, recountedAt = totals{}, time.Now()
	}

	// The mark of an earlier pass is settled: what is before it never has to be read again
	if next.transaction != 0 && oldestRunning >= next.transaction {
		advanced, err := addUp(ctx, tx, settled, next.postingID)
		if err != nil {
			return nil, err
		}

		if advanced.inFlight, err = readOpenSagas(ctx, tx, settled, advanced); err != nil {
			return nil, err
		}

		settled, next = advanced, mark{}
	}

	if next.transaction == 0 {
		next = end
	}

	current, err := addUp(ctx, tx, settled, math.MaxInt64)
	if err != nil {
		return nil, err
	}

	books, position := booksOf(current)

	if err := readInFlightSagas(ctx, tx, settled, current.transitIDs(), stuckBefore, books, position); err != nil {
		return nil, err
	}

	drifts := r.drifts
	if recount || len(drifts) > 0 {
		if drifts, err = readBalanceDrift(ctx, tx); err != nil {
			return nil, err
		}
	}

	for currency, off := range drifts {
		if i, known := position[currency]; known {
			books[i].CachedBalanceDrift = off.amount
			books[i].DriftedAccounts = off.accounts
		}
	}

	// Only a pass that read everything moves on: one that failed is simply done again
	r.settled, r.next, r.drifts, r.recountedAt = settled, next, drifts, recountedAt

	return books, nil
}

// transitIDs names the transit account of every currency.
func (t totals) transitIDs() []string {
	ids := make([]string, 0, len(t.postings))
	for currency := range t.postings {
		ids = append(ids, entity.TransitAccountID(currency))
	}

	return ids
}

// addUp adds the postings after the totals, up to and including one, and returns the new totals.
// The sagas in flight are left to readOpenSagas.
func addUp(ctx context.Context, tx pgx.Tx, from totals, upTo int64) (totals, error) {
	sums, err := readSums(ctx, tx, selectPostingSums, from.postingID, upTo)
	if err != nil {
		return totals{}, fmt.Errorf("failed to read the sum of the postings: %w", err)
	}

	to := totals{postingID: upTo, postings: plus(from.postings, sums)}

	if sums, err = readSums(ctx, tx, selectTransitSums, to.transitIDs(), from.postingID, upTo); err != nil {
		return totals{}, fmt.Errorf("failed to read the transit balances: %w", err)
	}

	to.transit = plus(from.transit, sums)

	return to, nil
}

// readOpenSagas names the sagas debited up to a posting that are still in flight, given the ones
// that were in flight at an earlier one.
func readOpenSagas(ctx context.Context, tx pgx.Tx, from, to totals) ([]string, error) {
	rows, err := tx.Query(ctx, selectOpenSagas, sagaArgs(to.transitIDs(), from, to.postingID)...)
	if err != nil {
		return nil, fmt.Errorf("failed to query the open sagas: %w", err)
	}

	open, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("failed to read the open sagas: %w", err)
	}

	return open, nil
}

// sagaArgs are the arguments of candidateSagas: the sagas in flight at the totals, and the ones
// debited after them up to a posting.
func sagaArgs(transitIDs []string, from totals, upTo int64) []any {
	// A nil slice would be NULL, and nothing equals any of NULL
	known := from.inFlight
	if known == nil {
		known = []string{}
	}

	return []any{transitIDs, entity.StepDebit, []string{entity.StepCredit, entity.StepReversal}, from.postingID, upTo, known}
}

// readSums reads one amount per currency.
func readSums(ctx context.Context, tx pgx.Tx, query string, args ...any) (map[string]int64, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}

	var (
		currency string
		amount   int64
	)

	sums := map[string]int64{}

	_, err = pgx.ForEachRow(rows, []any{&currency, &amount}, func() error {
		sums[currency] = amount
		return nil
	})

	return sums, err
}

// plus adds two sets of amounts, currency by currency, and changes neither.
func plus(a, b map[string]int64) map[string]int64 {
	sum := make(map[string]int64, len(a)+len(b))
	maps.Copy(sum, a)

	for currency, amount := range b {
		sum[currency] += amount
	}

	return sum
}

// booksOf starts the books of each currency, in order, and says where each one is.
func booksOf(t totals) ([]entity.CurrencyBooks, map[string]int) {
	books := make([]entity.CurrencyBooks, 0, len(t.postings))
	position := make(map[string]int, len(t.postings))

	for i, currency := range slices.Sorted(maps.Keys(t.postings)) {
		position[currency] = i
		books = append(books, entity.CurrencyBooks{
			Currency:       currency,
			PostingsSum:    t.postings[currency],
			TransitBalance: t.transit[currency],
		})
	}

	return books, position
}

// readInFlightSagas fills in the sagas of each currency that were debited and not yet credited
// or reversed, and which of them are stuck.
func readInFlightSagas(ctx context.Context, tx pgx.Tx, settled totals, transitIDs []string, stuckBefore time.Time, books []entity.CurrencyBooks, position map[string]int) error {
	if len(books) == 0 {
		return nil
	}

	args := append(sagaArgs(transitIDs, settled, math.MaxInt64), stuckBefore, entity.StuckSagaSample)

	rows, err := tx.Query(ctx, selectInFlightSagas, args...)
	if err != nil {
		return fmt.Errorf("failed to query the sagas in flight: %w", err)
	}

	var (
		inFlight      entity.CurrencyBooks
		oldestStuckAt *time.Time
	)

	_, err = pgx.ForEachRow(rows, []any{
		&inFlight.Currency, &inFlight.InFlightSagas, &inFlight.InFlightAmount,
		&inFlight.StuckSagas, &inFlight.StuckAmount, &oldestStuckAt, &inFlight.StuckSagaIDs,
	}, func() error {
		i, known := position[inFlight.Currency]
		if !known {
			return nil
		}

		books[i].InFlightSagas = inFlight.InFlightSagas
		books[i].InFlightAmount = inFlight.InFlightAmount
		books[i].StuckSagas = inFlight.StuckSagas
		books[i].StuckAmount = inFlight.StuckAmount
		books[i].StuckSagaIDs = append([]string(nil), inFlight.StuckSagaIDs...)

		if oldestStuckAt != nil {
			books[i].OldestStuckAt = oldestStuckAt.UTC()
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to read the sagas in flight: %w", err)
	}

	return nil
}

// readBalanceDrift compares the balance kept on every customer account with its postings, and
// returns the currencies where any of them is off.
func readBalanceDrift(ctx context.Context, tx pgx.Tx) (map[string]drift, error) {
	rows, err := tx.Query(ctx, selectBalanceDrift)
	if err != nil {
		return nil, fmt.Errorf("failed to query the cached balances: %w", err)
	}

	var (
		currency string
		off      drift
	)

	drifts := map[string]drift{}

	_, err = pgx.ForEachRow(rows, []any{&currency, &off.amount, &off.accounts}, func() error {
		drifts[currency] = off
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read the cached balances: %w", err)
	}

	return drifts, nil
}
