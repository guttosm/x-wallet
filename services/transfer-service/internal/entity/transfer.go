// Package entity holds the domain entities of the transfer-service.
package entity

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"
)

// TransferStatus is the state of a transfer in its saga.
type TransferStatus string

// The states of a transfer.
//
// A transfer is REQUESTED when it is accepted. The fraud check moves it to FRAUD_APPROVED or
// REJECTED, the ledger debit to DEBITED (or REJECTED, without enough funds), and the credit to
// COMPLETED. If the credit fails the debit is undone: COMPENSATING, then REVERSED.
const (
	TransferRequested     TransferStatus = "REQUESTED"
	TransferFraudApproved TransferStatus = "FRAUD_APPROVED"
	TransferDebited       TransferStatus = "DEBITED"
	TransferCompleted     TransferStatus = "COMPLETED"
	TransferRejected      TransferStatus = "REJECTED"
	TransferCompensating  TransferStatus = "COMPENSATING"
	TransferReversed      TransferStatus = "REVERSED"
)

// allowedTransitions lists where a transfer can go from each state. A state with no entry is final.
var allowedTransitions = map[TransferStatus][]TransferStatus{
	TransferRequested:     {TransferFraudApproved, TransferRejected},
	TransferFraudApproved: {TransferDebited, TransferRejected},
	TransferDebited:       {TransferCompleted, TransferCompensating},
	TransferCompensating:  {TransferReversed},
}

// allStatuses is every state, in the order a transfer goes through them.
var allStatuses = []TransferStatus{
	TransferRequested,
	TransferFraudApproved,
	TransferDebited,
	TransferCompleted,
	TransferRejected,
	TransferCompensating,
	TransferReversed,
}

// IsValid reports whether the status is one of the states of a transfer.
func (s TransferStatus) IsValid() bool {
	for _, status := range allStatuses {
		if s == status {
			return true
		}
	}

	return false
}

// IsFinal reports whether the transfer can no longer change.
func (s TransferStatus) IsFinal() bool {
	return s.IsValid() && len(allowedTransitions[s]) == 0
}

// CanTransitionTo reports whether a transfer in this state may move to the next one.
//
// It returns true if the move is part of the saga.
func (s TransferStatus) CanTransitionTo(next TransferStatus) bool {
	for _, allowed := range allowedTransitions[s] {
		if allowed == next {
			return true
		}
	}

	return false
}

// requiresReason reports whether a transfer must say why it moved to this state.
func (s TransferStatus) requiresReason() bool {
	return s == TransferRejected || s == TransferCompensating
}

var (
	// ErrInvalidTransfer is returned when the data of a new transfer is not valid.
	ErrInvalidTransfer = errors.New("invalid transfer")

	// ErrInvalidTransition is returned when a transfer cannot move to the requested state.
	ErrInvalidTransition = errors.New("invalid transfer transition")
)

const maxAccountIDLength = 64

// currencyPattern is an ISO 4217 code: three uppercase letters.
var currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)

// Transition is one step in the life of a transfer.
type Transition struct {
	// The state it left. Empty for the first step, when it was created.
	From TransferStatus
	// The state it entered.
	To TransferStatus
	// Why, when the step is a failure (REJECTED or COMPENSATING). Empty for every other step.
	Reason string
	// When it happened.
	At time.Time
}

// Transfer is a movement of money between two accounts, and the saga that carries it out.
type Transfer struct {
	// The identifier of the transfer, a UUID v7. It is also the saga_id of its events.
	ID string
	// The account the money leaves.
	SourceAccountID string
	// The account the money goes to.
	DestinationAccountID string
	// The amount in minor units (cents). Always positive.
	Amount int64
	// The ISO 4217 code, e.g. BRL.
	Currency string
	// The current state.
	Status TransferStatus
	// Why the transfer was rejected or had to be reversed.
	FailureReason string
	// Starts at 1 and grows with every transition. Writers use it to detect a concurrent change.
	Version int
	// When the transfer was accepted.
	CreatedAt time.Time
	// When it last changed.
	UpdatedAt time.Time
	// Every state it went through, oldest first.
	Transitions []Transition
	// When the transfer was sent to a person for not reaching a final state within the SLA.
	// Nil otherwise.
	ReviewRequestedAt *time.Time
}

// NewTransfer accepts a new transfer.
//
//   - destinationAccountID: the account the money goes to. It must differ from the source.
//   - amount: the amount in minor units (cents). It must be positive.
//
// The error is ErrInvalidTransfer, saying what is wrong, if the data is not valid.
func NewTransfer(sourceAccountID, destinationAccountID string, amount int64, currency string, now time.Time) (*Transfer, error) {
	switch {
	case sourceAccountID == "" || len(sourceAccountID) > maxAccountIDLength:
		return nil, invalidTransfer("source account must have 1 to %d characters", maxAccountIDLength)
	case destinationAccountID == "" || len(destinationAccountID) > maxAccountIDLength:
		return nil, invalidTransfer("destination account must have 1 to %d characters", maxAccountIDLength)
	case sourceAccountID == destinationAccountID:
		return nil, invalidTransfer("source and destination accounts must be different")
	case amount <= 0:
		return nil, invalidTransfer("amount must be greater than zero")
	case !currencyPattern.MatchString(currency):
		return nil, invalidTransfer("currency must be an ISO 4217 code, such as BRL")
	}

	id, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("failed to generate the transfer id: %w", err)
	}

	now = now.UTC()

	return &Transfer{
		ID:                   id.String(),
		SourceAccountID:      sourceAccountID,
		DestinationAccountID: destinationAccountID,
		Amount:               amount,
		Currency:             currency,
		Status:               TransferRequested,
		Version:              1,
		CreatedAt:            now,
		UpdatedAt:            now,
		Transitions:          []Transition{{To: TransferRequested, At: now}},
	}, nil
}

// TransitionTo moves the transfer to the next state of its saga.
//
//   - Only the moves of the saga are accepted. A transfer in a final state does not move.
//   - On success the transition is added to the timeline and the version grows.
//   - The reason is kept, in the timeline and as FailureReason, only for the states that need one.
//     For any other state it is dropped, so the steps Reach passes through do not repeat the reason
//     of the state it is heading to.
//   - On failure the transfer is left as it was.
//   - reason: why. Required for REJECTED and COMPENSATING, ignored otherwise.
//
// The error is ErrInvalidTransition if the move is not allowed, or a reason is missing.
func (t *Transfer) TransitionTo(next TransferStatus, reason string, now time.Time) error {
	if !t.Status.CanTransitionTo(next) {
		return fmt.Errorf("%w: %s cannot move to %s", ErrInvalidTransition, t.Status, next)
	}

	if next.requiresReason() && reason == "" {
		return fmt.Errorf("%w: moving to %s needs a reason", ErrInvalidTransition, next)
	}

	// Only a failure has a reason to keep
	if next.requiresReason() {
		t.FailureReason = reason
	} else {
		reason = ""
	}

	now = now.UTC()

	t.Transitions = append(t.Transitions, Transition{From: t.Status, To: next, Reason: reason, At: now})
	t.Status = next
	t.Version++
	t.UpdatedAt = now

	return nil
}

// invalidTransfer builds an ErrInvalidTransfer that says what is wrong.
func invalidTransfer(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidTransfer, fmt.Sprintf(format, args...))
}
