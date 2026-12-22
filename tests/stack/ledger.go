package stack

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"
)

// statementPage is how many items are asked for at a time: the most the API hands out.
const statementPage = 100

// StatementItem is one posting of an account, as GET /accounts/{id}/statement returns it.
type StatementItem struct {
	// The journal entry the posting belongs to.
	EntryID string `json:"entry_id"`
	// DEBIT when the money left the account, CREDIT when it entered.
	Side string `json:"side"`
	// The amount, in minor units. Always positive.
	Amount int64 `json:"amount"`
	// The currency.
	Currency string `json:"currency"`
	// What the entry is.
	Description string `json:"description"`
	// The transfer that wrote the entry. It is the id of the transfer.
	SagaID string `json:"saga_id"`
	// The step of the saga that wrote the entry: DEBIT, CREDIT or REVERSAL, and SEED for a seed
	// deposit.
	Step string `json:"step"`
	// When the entry was written.
	CreatedAt time.Time `json:"created_at"`
}

// LedgerAPI is a client of the ledger-service.
type LedgerAPI struct {
	// The HTTP client.
	client *http.Client
	// Where the service listens on the host.
	baseURL string
}

// Balance reads what an account holds with GET /accounts/{id}/balance.
//
// The error is a *StatusError if the answer is not 200, such as the 404 of an account that does not
// exist.
func (a *LedgerAPI) Balance(ctx context.Context, accountID string) (int64, error) {
	var answer struct {
		Balance int64 `json:"balance"`
	}

	err := get(ctx, a.client, a.accountURL(accountID)+"/balance", &answer)

	return answer.Balance, err
}

// Statement reads every posting of an account with GET /accounts/{id}/statement.
//
// Follows the cursor of each page to the last one, so the cost grows with the history of the
// account.
//
// It returns the postings, newest first. The error is a *StatusError if an answer is not 200, such
// as the 404 of an account that does not exist.
func (a *LedgerAPI) Statement(ctx context.Context, accountID string) ([]StatementItem, error) {
	var items []StatementItem

	query := url.Values{"limit": {strconv.Itoa(statementPage)}}

	for {
		var page struct {
			Items      []StatementItem `json:"items"`
			NextCursor string          `json:"next_cursor"`
		}

		if err := get(ctx, a.client, a.accountURL(accountID)+"/statement?"+query.Encode(), &page); err != nil {
			return nil, err
		}

		items = append(items, page.Items...)

		if page.NextCursor == "" {
			return items, nil
		}

		query.Set("cursor", page.NextCursor)
	}
}

// SagaItems reads what one transfer did to an account.
//
// Reads the whole statement, as Statement does, and keeps the postings of the saga. Asserting on
// them is how a test checks the money of one transfer on an account that other transfers are moving
// at the same time.
//
// It returns the postings the saga wrote to the account, oldest first. Empty when it wrote none.
// The error is a *StatusError if an answer is not 200.
func (a *LedgerAPI) SagaItems(ctx context.Context, accountID, sagaID string) ([]StatementItem, error) {
	statement, err := a.Statement(ctx, accountID)
	if err != nil {
		return nil, err
	}

	items := make([]StatementItem, 0, 2)

	for _, item := range slices.Backward(statement) {
		if item.SagaID == sagaID {
			items = append(items, item)
		}
	}

	return items, nil
}

// accountURL returns the URL of an account of the ledger API.
func (a *LedgerAPI) accountURL(accountID string) string {
	return a.baseURL + "/accounts/" + url.PathEscape(accountID)
}
