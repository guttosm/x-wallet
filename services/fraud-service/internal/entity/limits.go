package entity

import (
	"errors"
	"fmt"
	"time"
)

// ErrInvalidLimits is returned when the thresholds of the rules cannot be used.
var ErrInvalidLimits = errors.New("invalid fraud limits")

// Limits are the thresholds of the rules.
type Limits struct {
	// The most one transfer may move, in minor units (cents).
	TransferAmount int64
	// The most an account may send in a day, in minor units, in each currency.
	DailyAmount int64
	// The most transfers an account may make within VelocityWindow.
	VelocityCount int
	// The period the velocity rule looks at.
	VelocityWindow time.Duration
}

// NewLimits creates the thresholds of the rules.
//
// The error is ErrInvalidLimits if any of them is not greater than zero, which would reject every
// transfer.
func NewLimits(transferAmount, dailyAmount int64, velocityCount int, velocityWindow time.Duration) (Limits, error) {
	switch {
	case transferAmount <= 0:
		return Limits{}, fmt.Errorf("%w: the limit of a transfer must be greater than zero", ErrInvalidLimits)
	case dailyAmount <= 0:
		return Limits{}, fmt.Errorf("%w: the daily limit must be greater than zero", ErrInvalidLimits)
	case velocityCount <= 0:
		return Limits{}, fmt.Errorf("%w: the number of transfers of the velocity rule must be greater than zero", ErrInvalidLimits)
	case velocityWindow <= 0:
		return Limits{}, fmt.Errorf("%w: the period of the velocity rule must be greater than zero", ErrInvalidLimits)
	}

	return Limits{
		TransferAmount: transferAmount,
		DailyAmount:    dailyAmount,
		VelocityCount:  velocityCount,
		VelocityWindow: velocityWindow,
	}, nil
}

// Activity is what an account already did, as far as the rules care.
type Activity struct {
	// What the account was already allowed to send on the day of the transfer, in its currency, in
	// minor units.
	DailyTotal int64
	// How many transfers of the account were approved within the velocity period of the transfer.
	RecentTransfers int
}

// Decide applies the rules to a transfer.
//
//   - The rules are checked in order, and the first one that is broken rejects the transfer: the
//     amount of the transfer, then the total of the day, then the number of recent transfers.
//   - A transfer that reaches a limit exactly is approved. It is rejected when it goes over.
//   - activity: what its account already did. Only approved transfers are part of it.
//
// It returns APPROVED, or REJECTED with the rule that was broken and the reason.
func (l Limits) Decide(transfer *Transfer, activity Activity, now time.Time) *Decision {
	decision := &Decision{
		TransferID:  transfer.ID,
		AccountID:   transfer.AccountID,
		Amount:      transfer.Amount,
		Currency:    transfer.Currency,
		RequestedAt: transfer.RequestedAt,
		Status:      DecisionApproved,
		DecidedAt:   now,
	}

	if rule, broken := l.brokenRule(transfer, activity); broken {
		decision.Status = DecisionRejected
		decision.Rule = rule
		decision.Reason = rule.Reason()
	}

	return decision
}

// VelocityRange returns the period in which the transfers of an account count for the velocity rule.
//
// The period goes one window back and one window forward, and both ends are left out. Transfers are
// not always checked in the order they were requested, so one that was requested later may already
// be approved. Counting both sides is what keeps any period of one window from holding more
// approved transfers than the limit, whatever the order they are checked in.
func (l Limits) VelocityRange(requestedAt time.Time) (after, before time.Time) {
	return requestedAt.Add(-l.VelocityWindow), requestedAt.Add(l.VelocityWindow)
}

// brokenRule returns the first rule the transfer breaks, if any.
func (l Limits) brokenRule(transfer *Transfer, activity Activity) (Rule, bool) {
	switch {
	case transfer.Amount > l.TransferAmount:
		return RuleTransferLimit, true
	// What is left of the day is compared, and not the sum, so that a large total cannot overflow
	case transfer.Amount > l.DailyAmount-activity.DailyTotal:
		return RuleDailyLimit, true
	case activity.RecentTransfers >= l.VelocityCount:
		return RuleVelocity, true
	}

	return "", false
}
