// Package dto holds the data transfer objects of the transfer-service API.
package dto

import "time"

// CreateTransferRequest represents the request body for starting a transfer.
type CreateTransferRequest struct {
	// The account the money leaves. Required, at most 64 characters.
	From string `json:"from" binding:"required,max=64"`
	// The account the money goes to. Required, at most 64 characters, and different from From.
	To string `json:"to" binding:"required,max=64"`
	// The amount in minor units (cents), so 1500 is 15.00. Required, greater than zero. It must be
	// an integer: money is never sent as a floating-point number.
	Amount int64 `json:"amount" binding:"required,gt=0"`
	// The ISO 4217 code, three uppercase letters, e.g. BRL. Required.
	Currency string `json:"currency" binding:"required,len=3,uppercase"`
}

// CreateTransferResponse represents the response body for an accepted transfer.
type CreateTransferResponse struct {
	// The identifier of the transfer, to follow it with GET /transfers/{id}.
	TransferID string `json:"transfer_id"`
	// The state of the transfer, REQUESTED when it is accepted.
	Status string `json:"status"`
}

// TransitionResponse represents one step in the life of a transfer.
type TransitionResponse struct {
	// The state it left. Omitted for the first step.
	From string `json:"from,omitempty"`
	// The state it entered.
	To string `json:"to"`
	// Why, for a failure. Omitted otherwise.
	Reason string `json:"reason,omitempty"`
	// When it happened.
	At time.Time `json:"at"`
}

// TransferResponse represents the response body for a transfer.
type TransferResponse struct {
	// The identifier of the transfer.
	ID string `json:"id"`
	// The account the money leaves.
	From string `json:"from"`
	// The account the money goes to.
	To string `json:"to"`
	// The amount in minor units (cents).
	Amount int64 `json:"amount"`
	// The ISO 4217 code.
	Currency string `json:"currency"`
	// The current state.
	Status string `json:"status"`
	// Why the transfer was rejected or reversed. Omitted otherwise.
	FailureReason string `json:"failure_reason,omitempty"`
	// When the transfer was sent to a person for taking longer than the SLA of the saga.
	// Omitted otherwise.
	ReviewRequestedAt *time.Time `json:"review_requested_at,omitempty"`
	// When the transfer was accepted.
	CreatedAt time.Time `json:"created_at"`
	// When it last changed.
	UpdatedAt time.Time `json:"updated_at"`
	// Every state it went through, oldest first.
	Timeline []TransitionResponse `json:"timeline"`
}
