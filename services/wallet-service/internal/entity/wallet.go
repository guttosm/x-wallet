// Package entity holds the wallet of a customer.
package entity

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Status is the state of a wallet.
type Status string

// The states of a wallet.
const (
	// Active: its account sends and receives money.
	Active Status = "ACTIVE"

	// Blocked: an administrator blocked it; its account receives no money.
	Blocked Status = "BLOCKED"
)

// accountPrefix starts the id of the ledger account of every wallet.
const accountPrefix = "wal-"

// maxReasonLength bounds the reason of a block.
const maxReasonLength = 500

var currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)

// Errors of the wallet.
var (
	// ErrInvalidWallet is returned for data a wallet cannot be opened with.
	ErrInvalidWallet = errors.New("invalid wallet")

	// ErrInvalidChange is returned for a change the wallet does not allow, such as a block without a reason.
	ErrInvalidChange = errors.New("invalid wallet change")
)

// Wallet is the wallet of a customer.
type Wallet struct {
	// The wallet, a UUID v7.
	ID string
	// The onboarding that opened it.
	OnboardingID string
	// Its owner, the user of the identity provider.
	UserID string
	// Its account in the ledger, wal-<ID>.
	AccountID string
	// The currency of the account.
	Currency string
	// ACTIVE or BLOCKED.
	Status Status
	// Why it is blocked. Empty when it is active.
	BlockReason string
	// Grows with every change.
	Version int
	// When it was opened.
	CreatedAt time.Time
	// When it last changed.
	UpdatedAt time.Time
}

// NewWallet opens a wallet.
//
// The error is ErrInvalidWallet if the data is not valid.
func NewWallet(onboardingID, userID, currency string, now time.Time) (*Wallet, error) {
	switch {
	case uuid.Validate(onboardingID) != nil:
		return nil, fmt.Errorf("%w: the onboarding id must be a UUID", ErrInvalidWallet)
	case strings.TrimSpace(userID) == "":
		return nil, fmt.Errorf("%w: the owner is required", ErrInvalidWallet)
	case !currencyPattern.MatchString(currency):
		return nil, fmt.Errorf("%w: currency must be an ISO 4217 code, such as BRL", ErrInvalidWallet)
	}

	id, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("failed to generate the wallet id: %w", err)
	}

	now = now.UTC()

	return &Wallet{
		ID: id.String(), OnboardingID: onboardingID, UserID: userID, AccountID: accountPrefix + id.String(),
		Currency: currency, Status: Active, Version: 1, CreatedAt: now, UpdatedAt: now,
	}, nil
}

// Block blocks the wallet.
//
// It returns true if the wallet changed; false if it was blocked already, which keeps its first
// reason. The error is ErrInvalidChange for a reason that is empty or too long.
func (w *Wallet) Block(reason string, now time.Time) (bool, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" || len(reason) > maxReasonLength {
		return false, fmt.Errorf("%w: a block needs a reason of 1 to %d characters", ErrInvalidChange, maxReasonLength)
	}

	if w.Status == Blocked {
		return false, nil
	}

	w.Status, w.BlockReason, w.UpdatedAt = Blocked, reason, now.UTC()

	return true, nil
}

// Unblock makes the wallet active again.
//
// It returns true if the wallet changed; false if it was active already.
func (w *Wallet) Unblock(now time.Time) bool {
	if w.Status == Active {
		return false
	}

	w.Status, w.BlockReason, w.UpdatedAt = Active, "", now.UTC()

	return true
}
