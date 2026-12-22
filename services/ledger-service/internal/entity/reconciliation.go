package entity

import "time"

// StuckSagaSample is how many stuck sagas a reconciliation names for each currency, the oldest
// first. The count is always exact; the ids are a place to start looking.
const StuckSagaSample = 5

// FindingKind names what a reconciliation found in the books of a currency.
type FindingKind string

// What a reconciliation can find. The first three are divergences: the books are wrong, and no
// event still to come will make them right. The last one is a warning: the books are sound, but
// a saga is taking longer than it should.
const (
	// FindingGlobalSum says the postings of a currency do not sum to zero, so money was created
	// or destroyed. Every entry is balanced (ADR-0012), which makes any other sum impossible.
	FindingGlobalSum FindingKind = "GLOBAL_SUM"

	// FindingTransitBalance says the transit account of a currency holds an amount that the sagas
	// between their debit and their credit or reversal do not explain.
	FindingTransitBalance FindingKind = "TRANSIT_BALANCE"

	// FindingCachedBalance says the balance kept on customer accounts is not the sum of their
	// postings. The postings are right by definition; the balance debits are checked against is not.
	FindingCachedBalance FindingKind = "CACHED_BALANCE"

	// FindingStuckSagas says sagas were debited longer ago than the grace period and were neither
	// credited nor reversed since. Their money is accounted for, in the transit account.
	FindingStuckSagas FindingKind = "STUCK_SAGAS"
)

// Finding is one thing a reconciliation found in the books of a currency.
type Finding struct {
	// What was found.
	Kind FindingKind
	// The currency whose books it is about.
	Currency string
	// What the books should say, in minor units: the amount in flight for TRANSIT_BALANCE, zero for
	// the others.
	Expected int64
	// What the books say, in minor units: the sum of the postings, the transit balance, how far the
	// cached balances are off in total, or the amount of the stuck sagas.
	Actual int64
	// How many sagas it is about: the ones in flight for TRANSIT_BALANCE, the stuck ones for
	// STUCK_SAGAS.
	Sagas int64
	// How many customer accounts have a wrong balance, for CACHED_BALANCE.
	Accounts int64
	// Up to StuckSagaSample of the stuck sagas, the oldest first.
	SagaIDs []string
	// When the oldest stuck saga was debited.
	OldestAt time.Time
}

// Difference is how far the books are from what they should say.
//
// It returns actual minus Expected, in minor units. Positive is money the books have and should
// not.
func (f Finding) Difference() int64 {
	return f.Actual - f.Expected
}

// IsDivergence reports whether the finding means the books are wrong.
//
// It returns true for GLOBAL_SUM, TRANSIT_BALANCE and CACHED_BALANCE, false for STUCK_SAGAS, which is
// a warning.
func (f Finding) IsDivergence() bool {
	return f.Kind == FindingGlobalSum || f.Kind == FindingTransitBalance || f.Kind == FindingCachedBalance
}

// CurrencyBooks is what a reconciliation reads about one currency, all of it at the same moment.
type CurrencyBooks struct {
	// The ISO 4217 code, e.g. BRL.
	Currency string
	// The credits minus the debits of every posting of the currency.
	PostingsSum int64
	// The balance of the transit account of the currency.
	TransitBalance int64
	// What the sagas in flight put into the transit account: the ones with a DEBIT entry and
	// neither CREDIT nor REVERSAL.
	InFlightAmount int64
	// How many sagas are in flight.
	InFlightSagas int64
	// How far the balances kept on customer accounts are from the sums of their postings, added up
	// without the signs so two errors cannot cancel out.
	CachedBalanceDrift int64
	// How many customer accounts are off.
	DriftedAccounts int64
	// The part of InFlightAmount whose sagas were debited before the grace period.
	StuckAmount int64
	// How many sagas in flight were debited before the grace period.
	StuckSagas int64
	// Up to StuckSagaSample of them, the oldest first.
	StuckSagaIDs []string
	// When the oldest of them was debited. Zero when none is stuck.
	OldestStuckAt time.Time
}

// UnexplainedTransit is the part of the transit balance no saga in flight accounts for.
//
// It returns the transit balance minus the amount in flight. Zero when the books are sound.
func (b CurrencyBooks) UnexplainedTransit() int64 {
	return b.TransitBalance - b.InFlightAmount
}

// Findings judges the books of the currency.
//
//   - GLOBAL_SUM when the postings do not sum to zero.
//   - TRANSIT_BALANCE when the transit balance is not exactly the amount in flight. With no saga in
//     flight that means a transit account that is not zero.
//   - CACHED_BALANCE when the balance kept on a customer account is not the sum of its postings.
//   - STUCK_SAGAS when sagas in flight were debited before the grace period. It is independent of
//     the others: stuck sagas explain their money, so they are no divergence by themselves.
//
// It returns what was found, in the order above. Empty when the books are sound and nothing is
// stuck.
func (b CurrencyBooks) Findings() []Finding {
	var findings []Finding

	if b.PostingsSum != 0 {
		findings = append(findings, Finding{
			Kind:     FindingGlobalSum,
			Currency: b.Currency,
			Actual:   b.PostingsSum,
		})
	}

	if b.UnexplainedTransit() != 0 {
		findings = append(findings, Finding{
			Kind:     FindingTransitBalance,
			Currency: b.Currency,
			Expected: b.InFlightAmount,
			Actual:   b.TransitBalance,
			Sagas:    b.InFlightSagas,
		})
	}

	if b.DriftedAccounts > 0 {
		findings = append(findings, Finding{
			Kind:     FindingCachedBalance,
			Currency: b.Currency,
			Actual:   b.CachedBalanceDrift,
			Accounts: b.DriftedAccounts,
		})
	}

	if b.StuckSagas > 0 {
		findings = append(findings, Finding{
			Kind:     FindingStuckSagas,
			Currency: b.Currency,
			Actual:   b.StuckAmount,
			Sagas:    b.StuckSagas,
			SagaIDs:  b.StuckSagaIDs,
			OldestAt: b.OldestStuckAt,
		})
	}

	return findings
}

// ReconciliationReport is the outcome of one reconciliation of the ledger.
type ReconciliationReport struct {
	// When the books were read.
	CheckedAt time.Time
	// What was read, one per currency that has postings.
	Books []CurrencyBooks
}

// Findings judges the books of every currency.
//
// It returns what was found, currency by currency. Empty when every currency is sound and nothing
// is stuck.
func (r ReconciliationReport) Findings() []Finding {
	var findings []Finding

	for _, books := range r.Books {
		findings = append(findings, books.Findings()...)
	}

	return findings
}

// Diverged reports whether the books of any currency are wrong.
//
// It returns true if any finding is a divergence. Stuck sagas alone do not make it true.
func (r ReconciliationReport) Diverged() bool {
	for _, finding := range r.Findings() {
		if finding.IsDivergence() {
			return true
		}
	}

	return false
}
