// Package entity holds the domain entities of the fraud-service.
package entity

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"
)

// ErrInvalidTransfer is returned when the data of a transfer to check is not valid.
var ErrInvalidTransfer = errors.New("invalid transfer")

// currencyPattern is an ISO 4217 code: three uppercase letters.
var currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)

// Transfer is what the fraud check knows about a transfer that was requested.
type Transfer struct {
	// The identifier of the transfer, a UUID.
	ID string
	// The source account, the one the money leaves. The rules are applied to it.
	AccountID string
	// The amount in minor units (cents). Always positive.
	Amount int64
	// The ISO 4217 code, e.g. BRL.
	Currency string
	// When the transfer was requested, in UTC. The rules are evaluated at this moment.
	RequestedAt time.Time
}

// NewTransfer creates a transfer to be checked.
//
// The time is kept in UTC and cut to microseconds, which is what PostgreSQL stores, so a transfer
// read back is equal to the one that was saved.
//
// The error is ErrInvalidTransfer saying what is wrong with the data.
func NewTransfer(id, accountID string, amount int64, currency string, requestedAt time.Time) (*Transfer, error) {
	switch {
	case uuid.Validate(id) != nil:
		return nil, fmt.Errorf("%w: id must be a UUID", ErrInvalidTransfer)
	case accountID == "":
		return nil, fmt.Errorf("%w: source account is required", ErrInvalidTransfer)
	case amount <= 0:
		return nil, fmt.Errorf("%w: amount must be greater than zero", ErrInvalidTransfer)
	case !currencyPattern.MatchString(currency):
		return nil, fmt.Errorf("%w: currency must be an ISO 4217 code in uppercase", ErrInvalidTransfer)
	case requestedAt.IsZero():
		return nil, fmt.Errorf("%w: the time of the request is required", ErrInvalidTransfer)
	}

	return &Transfer{
		ID:          id,
		AccountID:   accountID,
		Amount:      amount,
		Currency:    currency,
		RequestedAt: requestedAt.UTC().Truncate(time.Microsecond),
	}, nil
}

// Day returns the day the transfer counts for in the daily limit.
func (t *Transfer) Day() time.Time {
	return dayOf(t.RequestedAt)
}
