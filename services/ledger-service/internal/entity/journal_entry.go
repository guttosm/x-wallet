package entity

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
)

// PostingSide says which way a posting moves money.
type PostingSide string

// The sides of a posting. The balance of an account is its credits minus its debits, so a debit
// takes money out and a credit puts it in.
const (
	Debit  PostingSide = "DEBIT"
	Credit PostingSide = "CREDIT"
)

// IsValid reports whether the side is DEBIT or CREDIT.
func (s PostingSide) IsValid() bool {
	return s == Debit || s == Credit
}

// Posting is one side of a journal entry: a debit or a credit of one account.
type Posting struct {
	// The account the money leaves or enters.
	AccountID string
	// The ISO 4217 code of the amount. It must be the currency of the account.
	Currency string
	// DEBIT or CREDIT.
	Side PostingSide
	// The amount in minor units (cents). Always positive; the side gives the sign.
	Amount int64
}

// DebitOf builds the posting that takes an amount out of an account.
func DebitOf(accountID, currency string, amount int64) Posting {
	return Posting{AccountID: accountID, Currency: currency, Side: Debit, Amount: amount}
}

// CreditOf builds the posting that puts an amount into an account.
func CreditOf(accountID, currency string, amount int64) Posting {
	return Posting{AccountID: accountID, Currency: currency, Side: Credit, Amount: amount}
}

// ErrInvalidEntry is returned when a journal entry cannot be written as asked, which includes
// postings that do not sum to zero.
var ErrInvalidEntry = errors.New("invalid journal entry")

// JournalEntry is a movement of money: two or more postings that sum to zero in each currency,
// so money is moved and never created or destroyed. Entries are immutable; a mistake or a
// compensation is a new entry that reverses the old one.
type JournalEntry struct {
	// The identifier of the entry, a UUID v7.
	ID string
	// The saga that produced the entry, empty outside a saga.
	SagaID string
	// The step of the saga, e.g. DEBIT. One step writes one entry, ever.
	Step string
	// What the movement is, for whoever reads the books.
	Description string
	// The entry this one undoes, when it is a compensation.
	ReversesEntryID string
	// When it was written.
	CreatedAt time.Time
	// The sides of the movement.
	Postings []Posting
}

// NewJournalEntry writes a movement of money as a balanced entry.
//
//   - The debits and the credits of a currency are totalled apart and must be equal.
//   - A side whose total in a currency does not fit in an int64 is refused, so a sum that wrapped
//     around never passes for a balanced one.
//   - sagaID: the saga that produced it, a UUID. Empty outside a saga, together with step.
//   - step: the step of the saga. Empty outside a saga, together with sagaID.
//   - postings: the sides of the movement. At least two, summing to zero per currency.
//
// The error is ErrInvalidEntry, saying what is wrong, if the postings do not make a balanced entry.
func NewJournalEntry(sagaID, step, description string, postings []Posting, now time.Time) (*JournalEntry, error) {
	switch {
	case (sagaID == "") != (step == ""):
		return nil, invalidEntry("an entry of a saga needs both the saga and the step")
	case sagaID != "" && uuid.Validate(sagaID) != nil:
		return nil, invalidEntry("saga id must be a UUID")
	case len(postings) < 2:
		return nil, invalidEntry("an entry moves money between at least two sides")
	}

	// What each side moves in a currency. The sides are added apart, and never past what an
	// amount can hold: a sum that wrapped around would let an entry that creates money, such as
	// debits that add up to exactly 2^64 against no credit at all, look balanced.
	type sideTotals struct{ debits, credits int64 }

	totals := map[string]sideTotals{}

	for _, posting := range postings {
		switch {
		case posting.AccountID == "" || len(posting.AccountID) > maxAccountIDLength:
			return nil, invalidEntry("account id must have 1 to %d characters", maxAccountIDLength)
		case !currencyPattern.MatchString(posting.Currency):
			return nil, invalidEntry("currency must be an ISO 4217 code, such as BRL")
		case !posting.Side.IsValid():
			return nil, invalidEntry("posting side must be %s or %s", Debit, Credit)
		case posting.Amount <= 0:
			return nil, invalidEntry("posting amount must be greater than zero")
		}

		total := totals[posting.Currency]

		side := &total.debits
		if posting.Side == Credit {
			side = &total.credits
		}

		if posting.Amount > math.MaxInt64-*side {
			return nil, invalidEntry("the %s postings in %s add up to more than an amount can hold", posting.Side, posting.Currency)
		}

		*side += posting.Amount
		totals[posting.Currency] = total
	}

	for currency, total := range totals {
		if total.debits != total.credits {
			return nil, invalidEntry("postings do not sum to zero in %s", currency)
		}
	}

	id, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("failed to generate the entry id: %w", err)
	}

	return &JournalEntry{
		ID:          id.String(),
		SagaID:      sagaID,
		Step:        step,
		Description: description,
		CreatedAt:   now.UTC(),
		Postings:    append([]Posting(nil), postings...),
	}, nil
}

// PostingOn returns the first posting of the entry on a side.
//
// The entries of the saga have exactly one posting per side, so this is how the account and the
// amount of a step are read back from the books.
//
// It returns false if the entry has no posting on that side.
func (e *JournalEntry) PostingOn(side PostingSide) (Posting, bool) {
	for _, posting := range e.Postings {
		if posting.Side == side {
			return posting, true
		}
	}

	return Posting{}, false
}

// Reversal builds the entry of the REVERSAL step: the compensation that undoes this entry.
//
//   - The ledger is append-only, so an entry is never updated or deleted: the compensation is a new
//     entry that mirrors this one, each posting on the opposite side, and names it in
//     ReversesEntryID, so the history shows both (ADR-0012).
//   - The reversal belongs to the same saga, under the REVERSAL step, so UNIQUE (saga_id, step)
//     lets a saga be compensated once.
//
// The error is ErrInvalidEntry if this entry is not a saga entry, is itself a reversal, or has no
// postings to mirror.
func (e *JournalEntry) Reversal(now time.Time) (*JournalEntry, error) {
	switch {
	case e.SagaID == "":
		return nil, invalidEntry("only the entry of a saga step is reversed by a saga")
	case e.ReversesEntryID != "":
		return nil, invalidEntry("a reversal is not reversed: that would be the original entry again")
	}

	mirrored := make([]Posting, 0, len(e.Postings))

	for _, posting := range e.Postings {
		side := Debit
		if posting.Side == Debit {
			side = Credit
		}

		mirrored = append(mirrored, Posting{
			AccountID: posting.AccountID,
			Currency:  posting.Currency,
			Side:      side,
			Amount:    posting.Amount,
		})
	}

	reversal, err := NewJournalEntry(e.SagaID, StepReversal, "reversal of entry "+e.ID, mirrored, now)
	if err != nil {
		return nil, err
	}

	reversal.ReversesEntryID = e.ID

	return reversal, nil
}

// invalidEntry builds an ErrInvalidEntry that says what is wrong.
func invalidEntry(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidEntry, fmt.Sprintf(format, args...))
}
