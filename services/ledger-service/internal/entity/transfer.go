package entity

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// The steps of the transfer saga in the ledger. Each step writes exactly one journal entry,
// which UNIQUE (saga_id, step) enforces, so a step replayed under another event id posts nothing.
const (
	// StepDebit moves the amount from the source account to the transit account.
	StepDebit = "DEBIT"

	// StepCredit moves the amount from the transit account to the destination account.
	StepCredit = "CREDIT"

	// StepReversal gives the amount back to the source after a credit that failed.
	StepReversal = "REVERSAL"
)

// ErrInvalidTransfer is returned when the data of a transfer is not valid.
var ErrInvalidTransfer = errors.New("invalid transfer")

// Transfer is what the ledger knows about a transfer of the saga: the instruction it carries
// out, learned from TransferRequested. FraudApproved names only the transfer, so the accounts
// and the amount must already be here when it arrives.
type Transfer struct {
	// The identifier of the transfer, a UUID. It is also the saga_id of its entries.
	ID string
	// The account the money leaves.
	SourceAccountID string
	// The account the money goes to.
	DestinationAccountID string
	// The amount in minor units (cents). Always positive.
	Amount int64
	// The ISO 4217 code, e.g. BRL.
	Currency string
	// When the transfer was requested, in UTC.
	RequestedAt time.Time
}

// NewTransfer creates the ledger's record of a requested transfer.
//
// The time is kept in UTC and cut to microseconds, which is what PostgreSQL stores, so a transfer
// read back is equal to the one that was saved.
//
// The error is ErrInvalidTransfer saying what is wrong with the data.
func NewTransfer(id, sourceAccountID, destinationAccountID string, amount int64, currency string, requestedAt time.Time) (*Transfer, error) {
	switch {
	case uuid.Validate(id) != nil:
		return nil, invalidTransfer("id must be a UUID")
	case sourceAccountID == "" || len(sourceAccountID) > maxAccountIDLength:
		return nil, invalidTransfer("source account id must have 1 to %d characters", maxAccountIDLength)
	case destinationAccountID == "" || len(destinationAccountID) > maxAccountIDLength:
		return nil, invalidTransfer("destination account id must have 1 to %d characters", maxAccountIDLength)
	case sourceAccountID == destinationAccountID:
		return nil, invalidTransfer("a transfer moves money between two different accounts")
	case amount <= 0:
		return nil, invalidTransfer("amount must be greater than zero")
	case !currencyPattern.MatchString(currency):
		return nil, invalidTransfer("currency must be an ISO 4217 code, such as BRL")
	case requestedAt.IsZero():
		return nil, invalidTransfer("the time of the request is required")
	}

	return &Transfer{
		ID:                   id,
		SourceAccountID:      sourceAccountID,
		DestinationAccountID: destinationAccountID,
		Amount:               amount,
		Currency:             currency,
		RequestedAt:          requestedAt.UTC().Truncate(time.Microsecond),
	}, nil
}

// TransitAccountID returns the transit account that holds this transfer between its steps.
func (t *Transfer) TransitAccountID() string {
	return TransitAccountID(t.Currency)
}

// DebitEntry builds the entry of the DEBIT step: the amount leaves the source account and
// waits in the transit account, so the step is a balanced movement of its own (ADR-0012).
//
// The error is ErrInvalidEntry if the transfer cannot make a balanced entry.
func (t *Transfer) DebitEntry(now time.Time) (*JournalEntry, error) {
	return NewJournalEntry(t.ID, StepDebit, "transfer debit: source to transit", []Posting{
		DebitOf(t.SourceAccountID, t.Currency, t.Amount),
		CreditOf(t.TransitAccountID(), t.Currency, t.Amount),
	}, now)
}

// CreditEntry builds the entry of the CREDIT step: the amount leaves the transit account and
// reaches the destination account, completing the transfer.
//
// The error is ErrInvalidEntry if the transfer cannot make a balanced entry.
func (t *Transfer) CreditEntry(now time.Time) (*JournalEntry, error) {
	return NewJournalEntry(t.ID, StepCredit, "transfer credit: transit to destination", []Posting{
		DebitOf(t.TransitAccountID(), t.Currency, t.Amount),
		CreditOf(t.DestinationAccountID, t.Currency, t.Amount),
	}, now)
}

// invalidTransfer builds an ErrInvalidTransfer that says what is wrong.
func invalidTransfer(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidTransfer, fmt.Sprintf(format, args...))
}
