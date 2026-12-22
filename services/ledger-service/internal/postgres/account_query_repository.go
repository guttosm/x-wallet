package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The same balance a debit checks: see selectBalance.
const selectAccountBalance = `
SELECT a.id, a.currency,
       CASE a.type
           WHEN 'CUSTOMER' THEN a.balance
           ELSE (SELECT b.balance FROM account_balances AS b WHERE b.account_id = a.id)
       END
FROM accounts AS a
WHERE a.id = $1`

// The postings of an account are walked backwards on postings_account_idx (account_id, id):
// the page starts right below the last posting already seen, however deep it is.
const selectStatement = `
SELECT p.id, p.entry_id, p.side, p.amount, p.currency,
       e.description, e.saga_id, e.step, e.created_at
FROM postings AS p
JOIN journal_entries AS e ON e.id = p.entry_id
WHERE p.account_id = $1 AND p.id < $2
ORDER BY p.id DESC
LIMIT $3`

// AccountQueryRepository reads accounts, balances and statements from PostgreSQL.
type AccountQueryRepository struct {
	// The connection pool of the service database.
	pool *pgxpool.Pool
}

// NewAccountQueryRepository creates a new instance of AccountQueryRepository.
func NewAccountQueryRepository(pool *pgxpool.Pool) *AccountQueryRepository {
	return &AccountQueryRepository{pool: pool}
}

// FindAccount retrieves an account.
//
// It returns the account, or nil if there is none with this id.
func (r *AccountQueryRepository) FindAccount(ctx context.Context, accountID string) (*entity.Account, error) {
	return scanAccount(r.pool.QueryRow(ctx, selectAccount, accountID))
}

// FindBalance reads the balance of an account: its credits minus its debits.
//
// One statement, so the balance is the one of a single moment.
//
// It returns the balance, zero for an account with no postings, or nil if there is no account with
// this id.
func (r *AccountQueryRepository) FindBalance(ctx context.Context, accountID string) (*entity.AccountBalance, error) {
	var balance entity.AccountBalance

	err := r.pool.QueryRow(ctx, selectAccountBalance, accountID).Scan(&balance.AccountID, &balance.Currency, &balance.Balance)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to query the balance of the account: %w", err)
	}

	return &balance, nil
}

// FindStatement lists the postings of an account, newest first.
//
//   - before: only postings older than this one are listed. Zero starts from the newest.
//   - limit: how many postings to list at most.
//
// It returns the postings, newest first. Empty if the account has none left, or does not exist.
func (r *AccountQueryRepository) FindStatement(ctx context.Context, accountID string, before int64, limit int) ([]entity.StatementLine, error) {
	// No posting has an id this high, so the same statement serves the first page
	if before <= 0 {
		before = math.MaxInt64
	}

	rows, err := r.pool.Query(ctx, selectStatement, accountID, before, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to query the statement of the account: %w", err)
	}

	lines, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (entity.StatementLine, error) {
		var (
			line         entity.StatementLine
			side         string
			sagaID, step *string
			createdAt    time.Time
		)

		err := row.Scan(&line.PostingID, &line.EntryID, &side, &line.Amount, &line.Currency,
			&line.Description, &sagaID, &step, &createdAt)

		line.Side = entity.PostingSide(side)
		line.CreatedAt = createdAt.UTC()

		// Both are NULL for an entry written with no key. A seed deposit has them: the pair is
		// its idempotency key, with the step SEED.
		if sagaID != nil {
			line.SagaID = *sagaID
		}

		if step != nil {
			line.Step = *step
		}

		return line, err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read the statement of the account: %w", err)
	}

	return lines, nil
}
