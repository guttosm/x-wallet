package entity

import "time"

// AccountBalance is what an account holds at one moment.
type AccountBalance struct {
	// The account.
	AccountID string
	// The ISO 4217 code of the account, and so of the balance.
	Currency string
	// The credits of the account minus its debits, in minor units (cents). Derived from the
	// postings, never stored.
	Balance int64
}

// StatementLine is one posting of an account, as its statement shows it: the side of the entry
// that touched the account, with what the entry says about the movement.
type StatementLine struct {
	// The identifier of the posting. It grows with every posting, so it orders the statement.
	PostingID int64
	// The journal entry the posting belongs to, a UUID.
	EntryID string
	// DEBIT if the money left the account, CREDIT if it entered.
	Side PostingSide
	// The amount in minor units (cents). Always positive; the side gives the sign.
	Amount int64
	// The ISO 4217 code of the amount.
	Currency string
	// What the movement is, as the entry says.
	Description string
	// The saga that produced the entry, or the idempotency key of a seed deposit. Empty for an
	// entry written with no key.
	SagaID string
	// The step of the saga, e.g. DEBIT, or SEED for a seed deposit. Empty for an entry written with
	// no key.
	Step string
	// When the entry was written, in UTC.
	CreatedAt time.Time
}

// StatementPage is one page of the statement of an account, newest posting first.
type StatementPage struct {
	// The postings of the page. Empty for an account with no postings, or past the last one.
	Lines []StatementLine
	// The posting to continue after, which is the last one of this page. Zero on the last page.
	Next int64
}
