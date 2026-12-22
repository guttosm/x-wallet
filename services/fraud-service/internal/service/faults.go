package service

import (
	"context"

	"github.com/guttosm/x-wallet/pkg/chaos"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/jackc/pgx/v5"
)

// faultyService delays and fails the fraud check on purpose.
type faultyService struct {
	FraudService

	faults chaos.Faults
}

// WithFaults makes the fraud check slow or unreliable, for the chaos tests.
//
//   - Each event waits for the latency, then fails with chaos.ErrInjected at the error rate, before
//     anything is decided or written. The failure is temporary: the retry policy tries the event
//     again with backoff, and dead-letters it after its last attempt, as for a real outage.
//   - Without faults it returns next unchanged.
func WithFaults(next FraudService, faults chaos.Faults) FraudService {
	if !faults.Enabled() {
		return next
	}

	return &faultyService{FraudService: next, faults: faults}
}

// Evaluate injects the faults, and checks the transfer if the call is not one that fails.
func (s *faultyService) Evaluate(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	if err := s.faults.Inject(ctx); err != nil {
		return err
	}

	return s.FraudService.Evaluate(ctx, tx, envelope)
}
