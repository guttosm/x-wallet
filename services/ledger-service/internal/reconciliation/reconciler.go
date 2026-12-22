// Package reconciliation checks the books of the ledger from the outside, on an interval.
package reconciliation

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
)

// passTimeout bounds one pass. Most read only what is new and take milliseconds, but a recount reads
// the whole ledger, and one that is cut short is never done.
const passTimeout = 10 * time.Minute

// The outcomes of a pass, as the metric ledger.reconciliation.runs counts them.
const (
	outcomeOK       = "ok"
	outcomeDiverged = "diverged"
	outcomeFailed   = "failed"
)

// Reconciler checks that the books of the ledger still say what double entry promises.
type Reconciler struct {
	// Where the books are read from.
	repo Repository
	// Who is told what a pass found.
	alerter Alerter
	// How long the loop waits between two passes.
	interval time.Duration
	// How long a saga may stay between its debit and its credit or reversal.
	stuckAfter time.Duration

	mu sync.RWMutex
	// The report of the last pass that read the books, for the metrics.
	last *entity.ReconciliationReport
}

// NewReconciler creates a new instance of Reconciler.
//
//   - interval: how long the loop waits between two passes. Zero or less disables the loop.
//   - stuckAfter: how long a saga may stay in flight before it is reported as stuck. Zero or less
//     reports none.
//
// It returns the reconciler. Nothing runs until Start or Run is called.
func NewReconciler(repo Repository, alerter Alerter, interval, stuckAfter time.Duration) *Reconciler {
	return &Reconciler{repo: repo, alerter: alerter, interval: interval, stuckAfter: stuckAfter}
}

// Run reconciles the ledger once.
//
//   - Reads the books of every currency in one snapshot and judges them: the postings must sum to
//     zero, and the transit account must hold exactly what the sagas in flight put there.
//   - Every finding goes to the alerter: the divergences, and the sagas in flight for longer than
//     the grace period, which are a warning and not a divergence.
//   - Only reads. Several replicas can run it at the same time; each one alerts what it finds.
//
// It returns what was read and when. Its Findings and Diverged say what it means. On error, nothing
// is alerted then.
func (r *Reconciler) Run(ctx context.Context) (entity.ReconciliationReport, error) {
	checkedAt := now()

	books, err := r.repo.ReadBooks(ctx, r.stuckBefore(checkedAt))
	if err != nil {
		return entity.ReconciliationReport{}, fmt.Errorf("failed to reconcile the ledger: %w", err)
	}

	report := entity.ReconciliationReport{CheckedAt: checkedAt, Books: books}

	for _, finding := range report.Findings() {
		r.alerter.Alert(ctx, finding)
	}

	r.remember(report)

	return report, nil
}

// Start runs the reconciliation in the background.
//
//   - Reconciles once right away, so a service that restarts checks its books before anything else,
//     and then once every interval.
//   - A pass that fails, such as the database being down, is reported to the alerter and the loop
//     goes on: the next pass tries again.
//   - Reports the metrics ledger.reconciliation.runs, .postings_sum, .transit_unexplained,
//     .in_flight_sagas and .stuck_sagas.
//   - An interval of zero or less starts nothing, and says so in the log.
//
// The returned function stops the loop and waits for the pass in progress to end.
func (r *Reconciler) Start(ctx context.Context) (stop func()) {
	if r.interval <= 0 {
		slog.WarnContext(ctx, "Ledger reconciliation disabled: its interval is zero", "interval", r.interval.String())
		return func() {}
	}

	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	go func() {
		defer close(done)
		r.run(ctx)
	}()

	return func() {
		cancel()
		<-done
	}
}

// run reconciles on every tick until the context is cancelled.
func (r *Reconciler) run(ctx context.Context) {
	count, unregister, err := r.registerMetrics()
	if err != nil {
		slog.ErrorContext(ctx, "Ledger reconciliation metrics unavailable", "error", err)
	}
	defer unregister()

	slog.InfoContext(ctx, "Ledger reconciliation started",
		"interval", r.interval.String(), "stuck_after", r.stuckAfter.String())

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		if outcome := r.pass(ctx); outcome != "" {
			count(ctx, outcome)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// pass runs one reconciliation of the loop and says how it ended, or nothing if the loop was
// stopped in the middle of it.
func (r *Reconciler) pass(ctx context.Context) string {
	passCtx, cancel := context.WithTimeout(ctx, passTimeout)
	defer cancel()

	report, err := r.Run(passCtx)

	switch {
	case ctx.Err() != nil:
		// Stopped: whatever the pass returned says nothing about the books
		return ""
	case err != nil:
		r.alerter.Failed(ctx, err)
		return outcomeFailed
	case report.Diverged():
		return outcomeDiverged
	default:
		slog.DebugContext(ctx, "Ledger reconciled", "currencies", len(report.Books))
		return outcomeOK
	}
}

// stuckBefore is the moment before which a debit makes its saga stuck. With no grace period it
// is the zero time, which no debit is older than.
func (r *Reconciler) stuckBefore(checkedAt time.Time) time.Time {
	if r.stuckAfter <= 0 {
		return time.Time{}
	}

	return checkedAt.Add(-r.stuckAfter)
}

// remember keeps the report of a pass for the metrics.
func (r *Reconciler) remember(report entity.ReconciliationReport) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.last = &report
}

// lastReport returns the report of the last pass that read the books, or nil before the first.
func (r *Reconciler) lastReport() *entity.ReconciliationReport {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return r.last
}

// now is the clock of the reconciliation. The entries are written with microseconds, so the
// time is cut to that, as the ledger service does.
func now() time.Time {
	return time.Now().UTC().Truncate(time.Microsecond)
}
