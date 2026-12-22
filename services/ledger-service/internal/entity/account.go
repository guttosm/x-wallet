// Package entity holds the domain entities of the ledger-service.
package entity

import (
	"errors"
	"fmt"
	"regexp"
	"time"
)

// AccountType says whose money an account holds.
type AccountType string

// The types of an account.
//
// A CUSTOMER account holds the money of a wallet and never goes below zero. A SYSTEM account is
// the other side of the entries that bring money in or out of the ledger, like the transit
// account that holds a transfer between its debit and its credit, and may be negative.
const (
	AccountCustomer AccountType = "CUSTOMER"
	AccountSystem   AccountType = "SYSTEM"
)

// IsValid reports whether the type is one of the types of an account.
func (t AccountType) IsValid() bool {
	return t == AccountCustomer || t == AccountSystem
}

// AccountStatus is the state of an account.
type AccountStatus string

// The states of an account. A BLOCKED account cannot receive money, which makes the credit of a
// transfer to it fail and compensates the saga.
const (
	AccountActive  AccountStatus = "ACTIVE"
	AccountBlocked AccountStatus = "BLOCKED"
)

// ErrInvalidAccount is returned when the data of a new account is not valid.
var ErrInvalidAccount = errors.New("invalid account")

const maxAccountIDLength = 64

// currencyPattern is an ISO 4217 code: three uppercase letters.
var currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)

// Account is one holder of money in the ledger.
type Account struct {
	// The identifier of the account, the one transfers name in from and to.
	ID string
	// Whose money it holds, CUSTOMER or SYSTEM.
	Type AccountType
	// ACTIVE or BLOCKED.
	Status AccountStatus
	// The ISO 4217 code of every posting of the account, e.g. BRL.
	Currency string
	// When it was opened.
	CreatedAt time.Time
}

// NewAccount opens an account.
//
// The error is ErrInvalidAccount, saying what is wrong, if the data is not valid.
func NewAccount(id string, accountType AccountType, currency string, now time.Time) (*Account, error) {
	switch {
	case id == "" || len(id) > maxAccountIDLength:
		return nil, invalidAccount("account id must have 1 to %d characters", maxAccountIDLength)
	case !accountType.IsValid():
		return nil, invalidAccount("account type must be %s or %s", AccountCustomer, AccountSystem)
	case !currencyPattern.MatchString(currency):
		return nil, invalidAccount("currency must be an ISO 4217 code, such as BRL")
	}

	return &Account{
		ID:        id,
		Type:      accountType,
		Status:    AccountActive,
		Currency:  currency,
		CreatedAt: now.UTC(),
	}, nil
}

// transitAccountPrefix starts the id of the transit account of each currency.
const transitAccountPrefix = "transit:"

// TransitAccountID returns the id of the transit account of a currency.
//
// The transit account holds a transfer between its debit and its credit, so that each step of
// the saga is a balanced entry of its own (ADR-0012). Accounts are single-currency, so there is
// one transit account per currency, named after it.
func TransitAccountID(currency string) string {
	return transitAccountPrefix + currency
}

// NewTransitAccount opens the transit account of a currency.
//
// The error is ErrInvalidAccount if the currency is not a code.
func NewTransitAccount(currency string, now time.Time) (*Account, error) {
	return NewAccount(TransitAccountID(currency), AccountSystem, currency, now)
}

// Block stops the account from sending and receiving money.
//
// A BLOCKED account refuses every debit and every credit (Refusal). What it
// holds stays where it is. Blocking an account that is already blocked changes nothing.
func (a *Account) Block() {
	a.Status = AccountBlocked
}

// Unblock lets the account send and receive money again. Unblocking an active account
// changes nothing.
func (a *Account) Unblock() {
	a.Status = AccountActive
}

// MayGoNegative reports whether the account may be debited below zero.
//
// A CUSTOMER account holds the money of a wallet and is never overdrawn: a debit checks its balance
// first. A SYSTEM account is the other side of the money entering or leaving the ledger, like the
// transit account, and its balance is not checked (ADR-0012).
//
// It returns true for a SYSTEM account.
func (a *Account) MayGoNegative() bool {
	return a.Type == AccountSystem
}

// Refusal is the code of why the ledger does not move money from or to an account.
//
// It is the reason in the logs. The InsufficientFunds event has no reason field, so the client reads
// a generic one from the transfer-service, and CreditFailed carries the text of CreditRefusal.
type Refusal string

// The reasons a debit or a credit is refused for.
const (
	RefusalInsufficientFunds Refusal = "insufficient_funds"
	RefusalAccountBlocked    Refusal = "account_blocked"
	RefusalCurrencyMismatch  Refusal = "currency_mismatch"
	RefusalAccountNotFound   Refusal = "account_not_found"
)

// Refusal says why the account cannot be debited or credited, before any balance check.
//
// It returns an empty code when the account can move money in the currency.
func (a *Account) Refusal(currency string) Refusal {
	switch {
	case a.Status != AccountActive:
		return RefusalAccountBlocked
	case a.Currency != currency:
		return RefusalCurrencyMismatch
	}

	return ""
}

// CreditRefusal says why the account cannot receive money.
//
// The text becomes the reason of the CreditFailed event, in words an operator can read.
//
// It returns why the credit is refused, or an empty text when the account can be credited.
func (a *Account) CreditRefusal(currency string) string {
	switch a.Refusal(currency) {
	case RefusalAccountBlocked:
		return "destination account is blocked"
	case RefusalCurrencyMismatch:
		return "destination account does not hold " + currency
	case RefusalInsufficientFunds, RefusalAccountNotFound:
		// Not something an account says of itself
	}

	return ""
}

// invalidAccount builds an ErrInvalidAccount that says what is wrong.
func invalidAccount(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidAccount, fmt.Sprintf(format, args...))
}
