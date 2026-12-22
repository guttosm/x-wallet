package stack

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// maxAnswer is the most that is read of an answer: enough for a page of a statement, and small
// enough for an error that quotes the answer to stay readable.
const maxAnswer = 1 << 20

// The states of a transfer, as GET /transfers/{id} names them (docs/transfers.md).
const (
	StatusRequested     = "REQUESTED"
	StatusFraudApproved = "FRAUD_APPROVED"
	StatusDebited       = "DEBITED"
	StatusCompleted     = "COMPLETED"
	StatusRejected      = "REJECTED"
	StatusCompensating  = "COMPENSATING"
	StatusReversed      = "REVERSED"
)

// StatusError is the answer of an API that was not the one the call expects, such as a 404 for
// an account that does not exist. Read it from an error with errors.As.
type StatusError struct {
	// The HTTP method of the request.
	Method string
	// The URL of the request.
	URL string
	// The HTTP status of the answer.
	Status int
	// The body of the answer.
	Body string
}

// Error describes the request and the answer it got.
func (e *StatusError) Error() string {
	return fmt.Sprintf("%s %s answered %d: %s", e.Method, e.URL, e.Status, e.Body)
}

// TransferRequest is the body of POST /transfers.
type TransferRequest struct {
	// The account the money leaves.
	From string `json:"from"`
	// The account the money goes to.
	To string `json:"to"`
	// The amount, in minor units.
	Amount int64 `json:"amount"`
	// The ISO 4217 code of the currency.
	Currency string `json:"currency"`
}

// Accepted is the answer of POST /transfers.
type Accepted struct {
	// The id of the transfer.
	TransferID string `json:"transfer_id"`
	// The state of the transfer when the request was answered.
	Status string `json:"status"`
	// Whether the answer is the stored one of an earlier request with the same Idempotency-Key.
	Replayed bool `json:"-"`
}

// Transition is one entry of the timeline of a transfer.
type Transition struct {
	// The state the transfer left. Empty for the first entry.
	From string `json:"from"`
	// The state the transfer entered.
	To string `json:"to"`
	// Why, when the transfer entered REJECTED or COMPENSATING.
	Reason string `json:"reason"`
}

// Transfer is the answer of GET /transfers/{id}.
type Transfer struct {
	// The id of the transfer, which is also the saga id of its events and ledger entries.
	ID string `json:"id"`
	// The account the money leaves.
	From string `json:"from"`
	// The account the money goes to.
	To string `json:"to"`
	// The amount, in minor units.
	Amount int64 `json:"amount"`
	// The currency.
	Currency string `json:"currency"`
	// The state of the transfer.
	Status string `json:"status"`
	// Why the transfer was rejected or reversed. Empty otherwise.
	FailureReason string `json:"failure_reason"`
	// The states the transfer entered, oldest first.
	Timeline []Transition `json:"timeline"`
}

// Final reports whether the saga of the transfer is over.
//
// It returns true when the transfer is COMPLETED, REJECTED or REVERSED.
func (t *Transfer) Final() bool {
	return t.Status == StatusCompleted || t.Status == StatusRejected || t.Status == StatusReversed
}

// TransferAPI is a client of the transfer-service.
type TransferAPI struct {
	// The HTTP client.
	client *http.Client
	// Where the service listens on the host.
	baseURL string
}

// Start asks for a transfer with POST /transfers.
//
//   - The transfer is only accepted: the saga runs behind the request. Call WaitFinal for its
//     outcome.
//   - idempotencyKey: the Idempotency-Key of the request. The same key with the same request starts
//     the transfer once.
//
// It returns the id of the transfer, and whether the answer was replayed. The error is a
// *StatusError if the answer is not 202.
func (a *TransferAPI) Start(ctx context.Context, idempotencyKey string, transfer TransferRequest) (Accepted, error) {
	body, err := json.Marshal(transfer)
	if err != nil {
		return Accepted{}, fmt.Errorf("failed to encode the transfer: %w", err)
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+"/transfers", bytes.NewReader(body))
	if err != nil {
		return Accepted{}, err
	}

	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", idempotencyKey)

	var accepted Accepted

	header, err := do(a.client, request, http.StatusAccepted, &accepted)
	if err != nil {
		return Accepted{}, err
	}

	accepted.Replayed = header.Get("Idempotency-Replayed") == "true"

	return accepted, nil
}

// Get reads a transfer with GET /transfers/{id}.
//
// The error is a *StatusError if the answer is not 200.
func (a *TransferAPI) Get(ctx context.Context, id string) (Transfer, error) {
	var transfer Transfer

	err := get(ctx, a.client, a.baseURL+"/transfers/"+url.PathEscape(id), &transfer)

	return transfer, err
}

// WaitFinal waits until the saga of a transfer is over.
//
//   - Reads the transfer until it is COMPLETED, REJECTED or REVERSED.
//   - A read that fails is tried again, so the wait survives a transfer-service that is restarting.
//     Only a 404 ends it at once: a transfer that does not exist never ends.
//   - ctx: the context for the operation. The wait ends with it.
//
// It returns the transfer in its final state, or as it was last read when the wait gave up. It
// fails if the transfer does not exist or is not final when the context ends.
func (a *TransferAPI) WaitFinal(ctx context.Context, id string) (Transfer, error) {
	var (
		last    Transfer
		unknown error
	)

	err := poll(ctx, func(ctx context.Context) error {
		transfer, err := a.Get(ctx, id)

		var status *StatusError
		if errors.As(err, &status) && status.Status == http.StatusNotFound {
			unknown = err

			return nil
		}

		if err != nil {
			return err
		}

		last = transfer
		if !transfer.Final() {
			return fmt.Errorf("transfer %s is still %s", id, transfer.Status)
		}

		return nil
	})
	if err == nil {
		err = unknown
	}

	return last, err
}

// get reads a URL and decodes the JSON of a 200 answer into out.
func get(ctx context.Context, client *http.Client, target string, out any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}

	_, err = do(client, request, http.StatusOK, out)

	return err
}

// do sends a request, decodes the JSON of the answer into out, when out is not nil, and returns
// the headers of the answer. An answer with another status than want is a *StatusError.
func do(client *http.Client, request *http.Request, want int, out any) (http.Header, error) {
	response, err := client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("%s %s failed: %w", request.Method, request.URL, err)
	}
	defer func() { _ = response.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(response.Body, maxAnswer))
	if err != nil {
		return nil, fmt.Errorf("failed to read the answer of %s %s: %w", request.Method, request.URL, err)
	}

	if response.StatusCode != want {
		return nil, &StatusError{Method: request.Method, URL: request.URL.String(), Status: response.StatusCode, Body: string(body)}
	}

	if out != nil {
		if err := json.Unmarshal(body, out); err != nil {
			return nil, fmt.Errorf("failed to decode the answer of %s %s: %w", request.Method, request.URL, err)
		}
	}

	return response.Header, nil
}
