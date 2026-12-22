// Package postgres implements the ledger-service repositories on PostgreSQL.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/jackc/pgx/v5"
)

const insertAccount = `
INSERT INTO accounts (id, type, status, currency, created_at)
VALUES ($1, $2, $3, $4, $5)`

// No conflict target: accounts has two unique indexes, its key and (id, currency). Naming one
// would leave the other to end a concurrent insert of the same account with a unique violation.
const insertAccountIfAbsent = insertAccount + `
ON CONFLICT DO NOTHING`

const selectAccount = `
SELECT id, type, status, currency, created_at
FROM accounts
WHERE id = $1`

// The row stays locked until the transaction ends, so a balance checked after this read is
// still true when the postings are written.
const selectAccountForUpdate = selectAccount + `
FOR UPDATE`

const updateAccountStatus = `
UPDATE accounts
SET status = $2
WHERE id = $1`

const insertEntry = `
INSERT INTO journal_entries (id, saga_id, step, description, reverses_entry_id, created_at)
VALUES ($1, $2, $3, $4, $5, $6)`

const insertPosting = `
INSERT INTO postings (entry_id, account_id, currency, side, amount)
VALUES ($1, $2, $3, $4, $5)`

const selectEntryBySagaStep = `
SELECT id, saga_id, step, description, reverses_entry_id, created_at
FROM journal_entries
WHERE saga_id = $1 AND step = $2`

const selectPostingsOfEntry = `
SELECT account_id, currency, side, amount
FROM postings
WHERE entry_id = $1
ORDER BY id`

// A customer account keeps its balance on its row, written with each posting. A system account does
// not, so its postings are added up; the view is only read for those.
const selectBalance = `
SELECT CASE a.type
           WHEN 'CUSTOMER' THEN a.balance
           ELSE (SELECT b.balance FROM account_balances AS b WHERE b.account_id = a.id)
       END
FROM accounts AS a
WHERE a.id = $1`

const insertTransfer = `
INSERT INTO transfers (id, source_account_id, destination_account_id, amount, currency, requested_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (id) DO NOTHING`

const selectTransfer = `
SELECT id, source_account_id, destination_account_id, amount, currency, requested_at
FROM transfers
WHERE id = $1`

// The row stays locked until the transaction ends, so the steps of one saga run one at a time.
const selectTransferForUpdate = selectTransfer + `
FOR UPDATE`

// LedgerRepository stores the ledger in PostgreSQL.
//
// Every method runs in the transaction it is given: a debit locks its account, checks the
// balance and writes its entry as one unit.
type LedgerRepository struct{}

// NewLedgerRepository creates a new instance of LedgerRepository.
func NewLedgerRepository() *LedgerRepository {
	return &LedgerRepository{}
}

// CreateAccount opens an account.
//
// It fails for an account that already exists.
func (r *LedgerRepository) CreateAccount(ctx context.Context, tx pgx.Tx, account *entity.Account) error {
	_, err := tx.Exec(ctx, insertAccount,
		account.ID, string(account.Type), string(account.Status), account.Currency, account.CreatedAt)
	if err != nil {
		return fmt.Errorf("failed to insert account: %w", err)
	}

	return nil
}

// EnsureAccount opens an account unless one with its id already exists.
//
//   - account: the account. An existing account is left exactly as it is.
//
// It returns true if it opened the account, and false if there was one.
func (r *LedgerRepository) EnsureAccount(ctx context.Context, tx pgx.Tx, account *entity.Account) (bool, error) {
	tag, err := tx.Exec(ctx, insertAccountIfAbsent,
		account.ID, string(account.Type), string(account.Status), account.Currency, account.CreatedAt)
	if err != nil {
		return false, fmt.Errorf("failed to ensure account: %w", err)
	}

	return tag.RowsAffected() == 1, nil
}

// FindAccountForUpdate retrieves an account with SELECT ... FOR UPDATE.
//
// Another transaction asking for the same row waits until this one ends. Locking the source account
// is what makes "check the balance, then post the debit" one step that two sagas cannot interleave
// (ADR-0012).
//
// It returns the account, locked, or nil if there is none with this id.
func (r *LedgerRepository) FindAccountForUpdate(ctx context.Context, tx pgx.Tx, accountID string) (*entity.Account, error) {
	return scanAccount(tx.QueryRow(ctx, selectAccountForUpdate, accountID))
}

// SaveAccountStatus writes the status of an account that changed, such as one that was blocked.
//
//   - tx: the transaction to write in. It should hold the row, read with FindAccountForUpdate.
//
// It fails for an account that does not exist.
func (r *LedgerRepository) SaveAccountStatus(ctx context.Context, tx pgx.Tx, account *entity.Account) error {
	tag, err := tx.Exec(ctx, updateAccountStatus, account.ID, string(account.Status))
	if err != nil {
		return fmt.Errorf("failed to update the status of the account: %w", err)
	}

	if tag.RowsAffected() == 0 {
		return errors.New("failed to update the status of the account: no such account")
	}

	return nil
}

// scanAccount reads an account from a row, or nil when there is none.
func scanAccount(row pgx.Row) (*entity.Account, error) {
	var (
		account      entity.Account
		kind, status string
		createdAt    time.Time
	)

	err := row.Scan(&account.ID, &kind, &status, &account.Currency, &createdAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to query account: %w", err)
	}

	account.Type = entity.AccountType(kind)
	account.Status = entity.AccountStatus(status)
	account.CreatedAt = createdAt.UTC()

	return &account, nil
}

// SaveEntry writes a journal entry and its postings.
//
//   - tx: the transaction to write in. The database checks the entry when it commits.
//   - entry: the entry. It must be balanced, which NewJournalEntry guarantees.
//
// It fails for a saga step that already wrote its entry.
func (r *LedgerRepository) SaveEntry(ctx context.Context, tx pgx.Tx, entry *entity.JournalEntry) error {
	_, err := tx.Exec(ctx, insertEntry,
		entry.ID, nullable(entry.SagaID), nullable(entry.Step), entry.Description,
		nullable(entry.ReversesEntryID), entry.CreatedAt)
	if err != nil {
		return fmt.Errorf("failed to insert journal entry: %w", err)
	}

	for _, posting := range entry.Postings {
		_, err := tx.Exec(ctx, insertPosting,
			entry.ID, posting.AccountID, posting.Currency, string(posting.Side), posting.Amount)
		if err != nil {
			return fmt.Errorf("failed to insert posting: %w", err)
		}
	}

	return nil
}

// Balance reads the balance of an account: its credits minus its debits.
//
// For a customer account it is one row, however long its history is.
//
// It returns the balance in minor units. Zero for an account with no postings. It fails for an
// account that does not exist.
func (r *LedgerRepository) Balance(ctx context.Context, tx pgx.Tx, accountID string) (int64, error) {
	var balance int64

	if err := tx.QueryRow(ctx, selectBalance, accountID).Scan(&balance); err != nil {
		return 0, fmt.Errorf("failed to query the balance of the account: %w", err)
	}

	return balance, nil
}

// FindEntryBySagaStep retrieves the entry a saga step wrote, with its postings.
//
// It returns the entry with its postings, nil if the step wrote none yet or the saga id is not a
// UUID.
func (r *LedgerRepository) FindEntryBySagaStep(ctx context.Context, tx pgx.Tx, sagaID, step string) (*entity.JournalEntry, error) {
	// A text that is not a UUID cannot be the id of any saga, and would only make the database complain
	if uuid.Validate(sagaID) != nil {
		return nil, nil
	}

	var (
		entry             entity.JournalEntry
		reversesEntryID   *string
		sagaOfEntry, kind string
		createdAt         time.Time
	)

	err := tx.QueryRow(ctx, selectEntryBySagaStep, sagaID, step).Scan(
		&entry.ID, &sagaOfEntry, &kind, &entry.Description, &reversesEntryID, &createdAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to query journal entry of saga %s step %s: %w", sagaID, step, err)
	}

	entry.SagaID = sagaOfEntry
	entry.Step = kind
	entry.CreatedAt = createdAt.UTC()

	if reversesEntryID != nil {
		entry.ReversesEntryID = *reversesEntryID
	}

	rows, err := tx.Query(ctx, selectPostingsOfEntry, entry.ID)
	if err != nil {
		return nil, fmt.Errorf("failed to query postings of entry %s: %w", entry.ID, err)
	}

	entry.Postings, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (entity.Posting, error) {
		var (
			posting entity.Posting
			side    string
		)

		err := row.Scan(&posting.AccountID, &posting.Currency, &side, &posting.Amount)
		posting.Side = entity.PostingSide(side)

		return posting, err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read postings of entry %s: %w", entry.ID, err)
	}

	return &entry, nil
}

// SaveTransfer records what the saga asked, as learned from TransferRequested.
//
// A transfer that is already recorded is left exactly as it is: the first record wins.
func (r *LedgerRepository) SaveTransfer(ctx context.Context, tx pgx.Tx, transfer *entity.Transfer) error {
	_, err := tx.Exec(ctx, insertTransfer,
		transfer.ID, transfer.SourceAccountID, transfer.DestinationAccountID,
		transfer.Amount, transfer.Currency, transfer.RequestedAt)
	if err != nil {
		return fmt.Errorf("failed to insert transfer: %w", err)
	}

	return nil
}

// FindTransferForUpdate retrieves what the saga asked with SELECT ... FOR UPDATE.
//
// Every step of a saga starts by taking this lock, so the steps of one transfer run one at a time
// even when their events arrive through different topics to different replicas.
//
// It returns the transfer, locked, or nil if this ledger has not learned it or the id is not a
// UUID.
func (r *LedgerRepository) FindTransferForUpdate(ctx context.Context, tx pgx.Tx, transferID string) (*entity.Transfer, error) {
	// A text that is not a UUID cannot be the id of any transfer, and would only make the database complain
	if uuid.Validate(transferID) != nil {
		return nil, nil
	}

	return scanTransfer(tx.QueryRow(ctx, selectTransferForUpdate, transferID))
}

// scanTransfer reads a transfer from a row, or nil when there is none.
func scanTransfer(row pgx.Row) (*entity.Transfer, error) {
	var (
		transfer    entity.Transfer
		requestedAt time.Time
	)

	err := row.Scan(
		&transfer.ID, &transfer.SourceAccountID, &transfer.DestinationAccountID,
		&transfer.Amount, &transfer.Currency, &requestedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to query transfer: %w", err)
	}

	transfer.RequestedAt = requestedAt.UTC()

	return &transfer, nil
}

// nullable turns the empty string into NULL, for the columns where empty means absent.
func nullable(s string) any {
	if s == "" {
		return nil
	}

	return s
}
