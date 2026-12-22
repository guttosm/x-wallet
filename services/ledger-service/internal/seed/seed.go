// Package seed opens the demo accounts of the ledger and deposits their initial balances.
package seed

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// Arg is the argument that makes the service seed its database instead of starting.
	Arg = "seed"

	// Step is the step a deposit of the seed is written under. With the key of the account as
	// the saga, UNIQUE (saga_id, step) lets an account receive its deposit once.
	Step = "SEED"

	// fundingAccountPrefix starts the id of the funding account of each currency.
	fundingAccountPrefix = "funding:"

	// uniqueViolation is the PostgreSQL error code of a row that breaks a UNIQUE constraint.
	uniqueViolation = "23505"
)

// ErrConflict is returned when the books already hold something the seed cannot build on, such
// as an account with the id of a demo account in another currency.
var ErrConflict = errors.New("seed conflicts with the books")

// depositNamespace is the namespace of the keys of the deposits. It must never change: another
// namespace gives every account another key, and the seed would deposit again.
var depositNamespace = uuid.NewSHA1(uuid.NameSpaceURL, []byte("https://github.com/guttosm/x-wallet/ledger-service/seed"))

// account is one account the seed wants in the books.
type account struct {
	id       string
	kind     entity.AccountType
	currency string
	balance  int64 // The deposit, in minor units. Zero is an account that receives none.
	blocked  bool
}

// demoAccounts are the customer accounts of the demo (README.md, docs/ledger.md). Amounts are
// in minor units: 100_000 is R$ 1.000,00. The blocked account has no balance, since a blocked
// account receives no money, and that includes the deposit of the seed.
var demoAccounts = []account{
	{id: "acc-001", kind: entity.AccountCustomer, currency: "BRL", balance: 100_000},
	{id: "acc-002", kind: entity.AccountCustomer, currency: "BRL", balance: 50_000},
	{id: "acc-003", kind: entity.AccountCustomer, currency: "BRL", balance: 25_000},
	{id: "acc-empty", kind: entity.AccountCustomer, currency: "BRL"},
	{id: "acc-blocked", kind: entity.AccountCustomer, currency: "BRL", blocked: true},
	{id: "acc-usd", kind: entity.AccountCustomer, currency: "USD", balance: 10_000},
}

// Result says what the seed found and did about one account.
type Result struct {
	// The account as the books hold it after the seed.
	Account entity.Account
	// Its balance after the seed, in minor units.
	Balance int64
	// true if this run opened the account, false if it already existed.
	Created bool
	// The amount this run deposited. Zero if the deposit was already made, or none was due.
	Deposited int64
	// true if this run blocked the account, false if it already was or is not meant to be.
	Blocked bool
}

// Requested reports whether the program was started to seed the database.
//
// It returns true if the first argument after the program name is "seed".
func Requested(args []string) bool {
	return len(args) > 1 && args[1] == Arg
}

// FundingAccountID returns the id of the funding account of a currency.
//
// The funding account is the other side of the deposits of the seed: a system account, which
// goes negative by what was deposited, so the books still sum to zero (ADR-0012).
func FundingAccountID(currency string) string {
	return fundingAccountPrefix + currency
}

// DepositKey returns the saga id the deposit of an account is written under.
//
// It is a UUID v5 of the account id, so every run of the seed gives the same account the same key.
// The deposit is not part of a saga: the saga id is only its idempotency key.
func DepositKey(accountID string) string {
	return uuid.NewSHA1(depositNamespace, []byte(accountID)).String()
}

// Run opens the demo accounts and deposits their initial balances, in one transaction.
//
//   - Opens one SYSTEM funding account per currency and the CUSTOMER accounts of the demo. Each
//     deposit is a balanced entry: debit the funding account, credit the customer account.
//   - Running it again changes nothing. An account is opened by an insert the primary key refuses
//     the second time, and a deposit by an entry UNIQUE (saga_id, step) refuses the second time,
//     under DepositKey. Nothing is checked first, so two runs at once cannot both deposit. An
//     account that exists is kept as it is, and gets its deposit if it has none.
//   - The key of a deposit is the account, not the amount: a new amount for an account that was
//     already seeded deposits nothing.
//   - Accounts are locked in ascending id order, as every operation that locks more than one.
//   - Either everything is committed or nothing is. What was done is logged after the commit.
//
// It returns what was found and done about each account, in ascending id order. The error is
// ErrConflict if an existing account cannot be used.
func Run(ctx context.Context, pool *pgxpool.Pool, repo service.LedgerRepository, now time.Time) ([]Result, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to begin the seed transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	results, err := seedAccounts(ctx, tx, repo, now)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit the seed: %w", err)
	}

	// Without the id, the balance or the amount: no line of the ledger names an account or its money
	for _, result := range results {
		slog.Info("Account seeded",
			"type", string(result.Account.Type),
			"status", string(result.Account.Status),
			logger.CurrencyKey, result.Account.Currency,
			"created", result.Created,
			"deposited", result.Deposited > 0,
			"blocked_now", result.Blocked,
		)
	}

	return results, nil
}

// plan lists every account the seed wants, in ascending id order: the demo accounts and the
// funding account of each of their currencies.
func plan() []account {
	wanted := slices.Clone(demoAccounts)
	funded := map[string]bool{}

	for _, demo := range demoAccounts {
		if funded[demo.currency] {
			continue
		}

		funded[demo.currency] = true
		wanted = append(wanted, account{
			id:       FundingAccountID(demo.currency),
			kind:     entity.AccountSystem,
			currency: demo.currency,
		})
	}

	slices.SortFunc(wanted, func(a, b account) int { return cmp.Compare(a.id, b.id) })

	return wanted
}

// seedAccounts does the work of Run in its transaction.
func seedAccounts(ctx context.Context, tx pgx.Tx, repo service.LedgerRepository, now time.Time) ([]Result, error) {
	wanted := plan()
	results := make([]Result, 0, len(wanted))

	// Every account is opened before any deposit, since a deposit posts to two of them
	for _, want := range wanted {
		result, err := openAccount(ctx, tx, repo, want, now)
		if err != nil {
			return nil, err
		}

		results = append(results, result)
	}

	for i, want := range wanted {
		if err := deposit(ctx, tx, repo, want, &results[i], now); err != nil {
			return nil, err
		}

		if err := block(ctx, tx, repo, want, &results[i]); err != nil {
			return nil, err
		}
	}

	// Read last: the balance of a funding account changes with every deposit
	for i := range results {
		balance, err := repo.Balance(ctx, tx, results[i].Account.ID)
		if err != nil {
			return nil, err
		}

		results[i].Balance = balance
	}

	return results, nil
}

// openAccount opens an account unless it exists, locks it and checks it is the account the
// seed wants: an account of another type or currency cannot take its place.
func openAccount(ctx context.Context, tx pgx.Tx, repo service.LedgerRepository, want account, now time.Time) (Result, error) {
	opened, err := entity.NewAccount(want.id, want.kind, want.currency, now)
	if err != nil {
		return Result{}, err
	}

	created, err := insertOnce(ctx, tx, func(savepoint pgx.Tx) error {
		return repo.CreateAccount(ctx, savepoint, opened)
	})
	if err != nil {
		return Result{}, err
	}

	stored, err := repo.FindAccountForUpdate(ctx, tx, want.id)
	if err != nil {
		return Result{}, err
	}

	if stored == nil {
		return Result{}, errors.New("an account is not in the books after being opened")
	}

	if stored.Type != want.kind || stored.Currency != want.currency {
		return Result{}, fmt.Errorf("%w: an account exists as %s in %s, the seed needs it as %s in %s",
			ErrConflict, stored.Type, stored.Currency, want.kind, want.currency)
	}

	return Result{Account: *stored, Created: created}, nil
}

// deposit credits an account with its initial balance, from the funding account of its
// currency, unless the deposit was already made.
func deposit(ctx context.Context, tx pgx.Tx, repo service.LedgerRepository, want account, result *Result, now time.Time) error {
	if want.balance == 0 {
		return nil
	}

	entry, err := entity.NewJournalEntry(DepositKey(want.id), Step, "seed deposit to "+want.id, []entity.Posting{
		entity.DebitOf(FundingAccountID(want.currency), want.currency, want.balance),
		entity.CreditOf(want.id, want.currency, want.balance),
	}, now)
	if err != nil {
		return err
	}

	deposited, err := insertOnce(ctx, tx, func(savepoint pgx.Tx) error {
		return repo.SaveEntry(ctx, savepoint, entry)
	})
	if err != nil || !deposited {
		return err
	}

	// The key decides first, so a seeded account someone blocked later is left alone. An entry
	// that was written is a credit like any other, and a blocked account receives none: the
	// error rolls the whole seed back.
	if refusal := result.Account.CreditRefusal(want.currency); refusal != "" {
		return fmt.Errorf("%w: an account cannot receive its deposit: %s", ErrConflict, refusal)
	}

	result.Deposited = want.balance

	return nil
}

// block blocks an account that is meant to be blocked and is not yet.
func block(ctx context.Context, tx pgx.Tx, repo service.LedgerRepository, want account, result *Result) error {
	if !want.blocked || result.Account.Status == entity.AccountBlocked {
		return nil
	}

	result.Account.Block()

	if err := repo.SaveAccountStatus(ctx, tx, &result.Account); err != nil {
		return err
	}

	result.Blocked = true

	return nil
}

// insertOnce runs an insert and reports whether it wrote its row, or the row was already there.
//
//   - The insert runs under a savepoint, because a failed statement would otherwise end the whole
//     transaction. A row refused by a UNIQUE constraint is one that already exists: the savepoint
//     is rolled back and the seed goes on.
//   - The constraint is what decides, not a read made before the insert. Two seeds running at the
//     same time insert the same row, the second waits for the first to commit and is then refused,
//     so neither writes it twice.
//
// It returns true if the row was written, false if it already existed. It fails if the insert fails
// for any other reason.
func insertOnce(ctx context.Context, tx pgx.Tx, insert func(pgx.Tx) error) (bool, error) {
	savepoint, err := tx.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to open a savepoint: %w", err)
	}

	insertErr := insert(savepoint)
	if insertErr == nil {
		if err := savepoint.Commit(ctx); err != nil {
			return false, fmt.Errorf("failed to release the savepoint: %w", err)
		}

		return true, nil
	}

	if err := savepoint.Rollback(ctx); err != nil {
		return false, errors.Join(insertErr, fmt.Errorf("failed to roll back to the savepoint: %w", err))
	}

	var pgErr *pgconn.PgError
	if errors.As(insertErr, &pgErr) && pgErr.Code == uniqueViolation {
		return false, nil
	}

	return false, insertErr
}
