// Package timeout watches the transfer sagas for the ones that take longer than their SLA.
//
// The transfer saga is a choreography: the transfer-service follows it but does not drive it, and
// the money is in the ledger, which reverses a debit by itself when a credit fails. A transfer that
// stays in flight past the SLA means a step was lost or a service is down for long: the watchdog
// sends it to a person (transfer_reviews, and review_requested_at in GET /transfers/{id}), logs it once, and
// reports how many are stuck, for a monitor to alert on.
package timeout

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// meterName names the meter of the watchdog.
const meterName = "github.com/guttosm/x-wallet/services/transfer-service/internal/timeout"

// passTimeout bounds one pass of the watchdog.
const passTimeout = 30 * time.Second

// Repository finds the stuck transfers. postgres.ReviewRepository implements it.
type Repository interface {
	FlagStuck(ctx context.Context, before, now time.Time) ([]entity.StuckTransfer, error)
	CountStuck(ctx context.Context, before time.Time) (map[entity.TransferStatus]int64, error)
}

// Watchdog looks for stuck transfers at a fixed interval.
type Watchdog struct {
	repo     Repository
	interval time.Duration
	sla      time.Duration
	now      func() time.Time

	mu    sync.RWMutex
	stuck map[entity.TransferStatus]int64
}

// NewWatchdog creates a new instance of Watchdog.
//
//   - interval: how often to look. Zero or less turns the watchdog off.
//   - sla: how long a transfer may go without moving before it is stuck. Zero or less turns the
//     watchdog off.
//
// It returns the watchdog. Nothing runs until Start is called.
func NewWatchdog(repo Repository, interval, sla time.Duration) *Watchdog {
	return &Watchdog{repo: repo, interval: interval, sla: sla, now: func() time.Time { return time.Now().UTC() }}
}

// Pass looks for stuck transfers once.
//
//   - Sends to review every transfer that is not final and has not moved for longer than the SLA,
//     and logs each one at WARN once: every replica runs the watchdog, and only the one whose
//     insert wins logs it.
//   - Counts the stuck transfers by state for the gauge transfer.stuck, whether they were sent to
//     review now or before. A transfer that finishes after being sent stops being counted.
func (w *Watchdog) Pass(ctx context.Context) ([]entity.StuckTransfer, error) {
	now := w.now()
	before := now.Add(-w.sla)

	flagged, err := w.repo.FlagStuck(ctx, before, now)
	if err != nil {
		return nil, err
	}

	for _, transfer := range flagged {
		// The transfer is its saga, so the line is found with the rest of what happened to it
		slog.WarnContext(logger.WithSagaID(ctx, transfer.ID), "Transfer stuck past its SLA, sent to review",
			logger.TransferIDKey, transfer.ID, "status", transfer.Status, "sla", w.sla.String())
	}

	counts, err := w.repo.CountStuck(ctx, before)
	if err != nil {
		return flagged, err
	}

	w.mu.Lock()
	w.stuck = counts
	w.mu.Unlock()

	return flagged, nil
}

// Start runs the watchdog in the background.
//
//   - Looks at once, then every interval. A pass that fails is logged at ERROR and the next one tries again.
//   - Reports the gauge transfer.stuck by status.
//   - Does nothing when the interval or the SLA is zero.
//
// The returned function stops the watchdog and waits for the pass in progress to end.
func (w *Watchdog) Start(ctx context.Context) (stop func()) {
	if w.interval <= 0 || w.sla <= 0 {
		slog.InfoContext(ctx, "Transfer watchdog off", "interval", w.interval.String(), "sla", w.sla.String())
		return func() {}
	}

	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	go func() {
		defer close(done)
		w.run(ctx)
	}()

	return func() {
		cancel()
		<-done
	}
}

// run passes every interval until ctx is cancelled.
func (w *Watchdog) run(ctx context.Context) {
	if registration, err := w.registerGauge(); err != nil {
		slog.ErrorContext(ctx, "Transfer watchdog metrics unavailable", "error", err)
	} else {
		defer func() { _ = registration.Unregister() }()
	}

	slog.InfoContext(ctx, "Transfer watchdog started", "interval", w.interval.String(), "sla", w.sla.String())

	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	for {
		start := time.Now()
		passCtx, cancel := context.WithTimeout(ctx, passTimeout)
		_, err := w.Pass(passCtx)
		cancel()

		if err != nil && ctx.Err() == nil {
			// Nobody else handles the error: until a pass works, no stuck transfer is found
			logger.DependencyFailure(ctx, logger.DependencyCall{
				Name: "database", Operation: "find_stuck_transfers", Duration: time.Since(start),
				Level: slog.LevelError, Err: err,
			})
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// registerGauge reports the stuck transfers of the last pass, by state.
func (w *Watchdog) registerGauge() (metric.Registration, error) {
	meter := otel.Meter(meterName)

	stuck, err := meter.Int64ObservableGauge("transfer.stuck",
		metric.WithDescription("Transfers not final and not moved for longer than the SLA of the saga, by status"),
		metric.WithUnit("{transfer}"))
	if err != nil {
		return nil, err
	}

	return meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		w.mu.RLock()
		defer w.mu.RUnlock()

		// Every state that can be stuck is reported, zero included, so the monitor sees it recover
		for _, status := range []entity.TransferStatus{
			entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompensating,
		} {
			observer.ObserveInt64(stuck, w.stuck[status], metric.WithAttributes(attribute.String("status", string(status))))
		}

		return nil
	}, stuck)
}
