// Package dto holds the data transfer objects of the ledger-service API.
package dto

import "time"

// BalanceResponse represents the response body for the balance of an account.
type BalanceResponse struct {
	// The account.
	AccountID string `json:"account_id"`
	// The ISO 4217 code of the account.
	Currency string `json:"currency"`
	// The balance in minor units (cents), so 1500 is 15.00. An integer: money is never sent as a
	// floating-point number.
	Balance int64 `json:"balance"`
}

// StatementItemResponse represents one posting of an account in its statement.
type StatementItemResponse struct {
	// The journal entry the posting belongs to.
	EntryID string `json:"entry_id"`
	// DEBIT if the money left the account, CREDIT if it entered.
	Side string `json:"side"`
	// The amount in minor units (cents). Always positive; the side gives the sign.
	Amount int64 `json:"amount"`
	// The ISO 4217 code.
	Currency string `json:"currency"`
	// What the movement is.
	Description string `json:"description"`
	// The saga that produced the entry, the id of the transfer. For a seed deposit, the key derived
	// from the account. Omitted for an entry written with no key.
	SagaID string `json:"saga_id,omitempty"`
	// The step of the saga: DEBIT, CREDIT or REVERSAL. SEED for a seed deposit. Omitted for an
	// entry written with no key.
	Step string `json:"step,omitempty"`
	// When the entry was written, in UTC.
	CreatedAt time.Time `json:"created_at"`
}

// StatementResponse represents the response body for one page of the statement of an account.
type StatementResponse struct {
	// The postings of the page, newest first. An empty list, never null.
	Items []StatementItemResponse `json:"items"`
	// What to send as cursor to read the next page. Omitted on the last page.
	NextCursor string `json:"next_cursor,omitempty"`
}
