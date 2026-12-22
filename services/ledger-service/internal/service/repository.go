package service

import (
	"context"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/jackc/pgx/v5"
)

// LedgerRepository defines the interface for interacting with the persistent storage of the ledger.
type LedgerRepository interface {
	// CreateAccount opens an account.
	//
	// It fails for an account that already exists.
	CreateAccount(ctx context.Context, tx pgx.Tx, account *entity.Account) error

	// EnsureAccount opens an account unless one with its id already exists.
	//
	//   - This is how the transit account of a currency is created idempotently by the first debit
	//     in that currency, in the same transaction as the entry that posts to it.
	//   - account: the account. An existing account is left exactly as it is.
	//
	// It returns true if it opened the account, and false if there was one.
	EnsureAccount(ctx context.Context, tx pgx.Tx, account *entity.Account) (bool, error)

	// FindAccountForUpdate retrieves an account with SELECT ... FOR UPDATE.
	//
	// Another transaction asking for the same row waits until this one ends, which is what makes a
	// balance checked under the lock still true when the postings are written (ADR-0012). An
	// operation that locks more than one account must lock in ascending account id order, so two
	// transfers in opposite directions cannot deadlock.
	//
	// It returns the account, locked, or nil if there is none with this id.
	FindAccountForUpdate(ctx context.Context, tx pgx.Tx, accountID string) (*entity.Account, error)

	// SaveAccountStatus writes the status of an account that changed, such as one that was blocked.
	//
	//   - tx: the transaction to write in. It should hold the row, read with FindAccountForUpdate.
	//
	// It fails for an account that does not exist.
	SaveAccountStatus(ctx context.Context, tx pgx.Tx, account *entity.Account) error

	// SaveEntry writes a journal entry and its postings.
	//
	//   - tx: the transaction to write in. The database checks the entry when it commits.
	//   - entry: the entry. It must be balanced, which NewJournalEntry guarantees.
	//
	// It fails for a saga step that already wrote its entry.
	SaveEntry(ctx context.Context, tx pgx.Tx, entry *entity.JournalEntry) error

	// FindEntryBySagaStep retrieves the entry a saga step wrote.
	//
	// UNIQUE (saga_id, step) guarantees there is at most one. Its postings come loaded, in the
	// order they were written, so a compensation can mirror them.
	//
	// It returns the entry with its postings, or nil if the step wrote none yet.
	FindEntryBySagaStep(ctx context.Context, tx pgx.Tx, sagaID, step string) (*entity.JournalEntry, error)

	// Balance reads the balance of an account: its credits minus its debits.
	//
	//   - tx: the transaction to read in. A debit reads it under the lock of the account.
	//
	// It returns the balance in minor units. Zero for an account with no postings. It fails for an
	// account that does not exist.
	Balance(ctx context.Context, tx pgx.Tx, accountID string) (int64, error)

	// SaveTransfer records what the saga asked, as learned from TransferRequested.
	//
	// A transfer that is already recorded is left exactly as it is, so the same request replayed
	// under another event id records nothing twice.
	SaveTransfer(ctx context.Context, tx pgx.Tx, transfer *entity.Transfer) error

	// FindTransferForUpdate retrieves what the saga asked with SELECT ... FOR UPDATE.
	//
	// Every step of a saga starts by taking this lock, so the steps of one transfer run one at a
	// time even when their events arrive through different topics to different replicas. Account
	// rows are locked after it, never before, which keeps the lock order consistent.
	//
	// It returns the transfer, locked, or nil if this ledger has not learned it, or the id is not a
	// UUID.
	FindTransferForUpdate(ctx context.Context, tx pgx.Tx, transferID string) (*entity.Transfer, error)
}

// AccountQueryRepository defines the interface for reading what the ledger knows about an account.
//
// It is the read side of the ledger, kept apart from LedgerRepository: the saga writes inside
// the transaction it is given and depends on none of these methods, and the API reads without one.
type AccountQueryRepository interface {
	// FindAccount retrieves an account.
	//
	// It returns the account, or nil if there is none with this id.
	FindAccount(ctx context.Context, accountID string) (*entity.Account, error)

	// FindBalance reads the derived balance of an account: its credits minus its debits.
	//
	// It returns the balance, zero for an account with no postings, or nil if there is no account
	// with this id.
	FindBalance(ctx context.Context, accountID string) (*entity.AccountBalance, error)

	// FindStatement lists the postings of an account, newest first.
	//
	//   - The page is cut by the id of the posting (keyset pagination), not by an offset, so a
	//     posting written between two pages neither repeats a line nor hides one.
	//   - before: only postings older than this one are listed. Zero starts from the newest.
	//   - limit: how many postings to list at most.
	//
	// It returns the postings, newest first. Empty if the account has none left, or does not exist.
	FindStatement(ctx context.Context, accountID string, before int64, limit int) ([]entity.StatementLine, error)
}
