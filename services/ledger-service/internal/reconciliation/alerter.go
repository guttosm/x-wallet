package reconciliation

import (
	"context"
	"log/slog"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
)

// The messages of the alerts. They are what a log-based alert rule matches, so they do not change.
const (
	divergedMessage = "Ledger reconciliation diverged"
	stuckMessage    = "Ledger reconciliation found stuck sagas"
	failedMessage   = "Ledger reconciliation failed"
)

// Alerter defines the interface for telling someone what a reconciliation found.
//
// The reconciler decides what is wrong and knows nothing about who hears of it: the log today,
// and a pager or a chat channel later, without changing the reconciler.
type Alerter interface {
	// Alert reports one finding of a pass.
	//
	//   - finding: what was found. Its IsDivergence tells a divergence from a warning.
	Alert(ctx context.Context, finding entity.Finding)

	// Failed reports a pass that could not read the books, so nothing is known about them.
	Failed(ctx context.Context, err error)
}

// LogAlerter reports what a reconciliation found in the log.
type LogAlerter struct {
	// Where the alerts are written.
	logger *slog.Logger
}

// The compiler checks that the alerter satisfies its interface.
var _ Alerter = (*LogAlerter)(nil)

// NewLogAlerter creates a new instance of LogAlerter.
func NewLogAlerter(logger *slog.Logger) *LogAlerter {
	return &LogAlerter{logger: logger}
}

// Alert writes one finding of a pass to the log.
//
//   - A divergence is an ERROR and stuck sagas are a WARN, each under a message of its own.
//   - Every alert carries check, currency, expected, actual and difference, in minor units.
//   - TRANSIT_BALANCE adds sagas, how many are in flight. CACHED_BALANCE adds accounts, how many
//     have a wrong balance. STUCK_SAGAS adds sagas, how many are stuck, oldest_debit_at and
//     saga_ids, up to entity.StuckSagaSample of them.
func (a *LogAlerter) Alert(ctx context.Context, finding entity.Finding) {
	attrs := []any{
		"check", string(finding.Kind),
		"currency", finding.Currency,
		"expected", finding.Expected,
		"actual", finding.Actual,
		"difference", finding.Difference(),
	}

	switch finding.Kind {
	case entity.FindingGlobalSum:
		// The sum of a currency is not about sagas: the attributes every alert carries say it all
	case entity.FindingTransitBalance:
		attrs = append(attrs, "sagas", finding.Sagas)
	case entity.FindingCachedBalance:
		attrs = append(attrs, "accounts", finding.Accounts)
	case entity.FindingStuckSagas:
		attrs = append(attrs, "sagas", finding.Sagas, "oldest_debit_at", finding.OldestAt, "saga_ids", finding.SagaIDs)
	}

	if finding.IsDivergence() {
		a.logger.ErrorContext(ctx, divergedMessage, attrs...)
		return
	}

	a.logger.WarnContext(ctx, stuckMessage, attrs...)
}

// Failed writes a pass that could not read the books to the log, as an ERROR.
func (a *LogAlerter) Failed(ctx context.Context, err error) {
	a.logger.ErrorContext(ctx, failedMessage, "error", err)
}
