package entity

import "time"

// DecisionStatus is the outcome of the fraud check of a transfer.
type DecisionStatus string

// The outcomes of a fraud check.
const (
	DecisionApproved DecisionStatus = "APPROVED"
	DecisionRejected DecisionStatus = "REJECTED"
)

// Rule names a rule of the fraud check.
type Rule string

// The rules, in the order they are checked. A transfer is rejected by the first one it breaks.
const (
	// RuleTransferLimit caps the amount of one transfer.
	RuleTransferLimit Rule = "TRANSFER_LIMIT"

	// RuleDailyLimit caps what an account sends in a day.
	RuleDailyLimit Rule = "DAILY_LIMIT"

	// RuleVelocity caps how many transfers an account makes in a short period.
	RuleVelocity Rule = "VELOCITY"
)

// Reason says why a transfer that breaks the rule is rejected.
//
// The text is published with the rejection and ends up as the failure_reason the client reads. It
// names the rule and not its threshold: the limits are not something to tell whoever is testing
// them.
//
// It returns the reason, or an empty text for a value that is not a rule.
func (r Rule) Reason() string {
	switch r {
	case RuleTransferLimit:
		return "transfer limit exceeded"
	case RuleDailyLimit:
		return "daily limit exceeded"
	case RuleVelocity:
		return "too many transfers in a short period"
	default:
		return ""
	}
}

// Decision is what the fraud check decided about a transfer.
type Decision struct {
	// The transfer that was checked.
	TransferID string
	// Its source account.
	AccountID string
	// Its amount in minor units (cents).
	Amount int64
	// Its ISO 4217 code.
	Currency string
	// When it was requested.
	RequestedAt time.Time
	// APPROVED or REJECTED.
	Status DecisionStatus
	// The rule that rejected it. Empty when it was approved.
	Rule Rule
	// Why it was rejected. Empty when it was approved.
	Reason string
	// When the decision was taken.
	DecidedAt time.Time
}

// Approved reports whether the transfer may go ahead.
func (d *Decision) Approved() bool {
	return d.Status == DecisionApproved
}

// Day returns the day the transfer counts for in the daily limit.
func (d *Decision) Day() time.Time {
	return dayOf(d.RequestedAt)
}

// dayOf returns midnight, in UTC, of the day of a moment.
func dayOf(moment time.Time) time.Time {
	year, month, day := moment.UTC().Date()

	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
}
