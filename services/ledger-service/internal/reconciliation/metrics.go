package reconciliation

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const meterName = "github.com/guttosm/x-wallet/services/ledger-service/internal/reconciliation"

// The attributes of the metrics.
const (
	currencyAttribute = "currency"
	outcomeAttribute  = "outcome"
)

// registerMetrics reports what the last pass read, each time the metrics are collected, and
// returns how the loop counts its passes.
//
// The gauges are per currency and are all zero while the books are sound and nothing is stuck,
// so an alert rule is "anything but zero". They keep the numbers of the last pass that read the
// books; the counter is what shows passes failing since then.
//
// When the metrics are unavailable the count does nothing and there is nothing to unregister,
// so the loop runs the same without them.
func (r *Reconciler) registerMetrics() (count func(ctx context.Context, outcome string), unregister func(), err error) {
	count = func(context.Context, string) {}
	unregister = func() {}

	meter := otel.Meter(meterName)

	runs, err := meter.Int64Counter("ledger.reconciliation.runs",
		metric.WithDescription("Reconciliation passes, by outcome: ok, diverged or failed"),
		metric.WithUnit("{run}"),
	)
	if err != nil {
		return count, unregister, err
	}

	postingsSum, err := meter.Int64ObservableGauge("ledger.reconciliation.postings_sum",
		metric.WithDescription("Credits minus debits of every posting of a currency, in minor units. Zero unless money was created or destroyed"),
	)
	if err != nil {
		return count, unregister, err
	}

	transitUnexplained, err := meter.Int64ObservableGauge("ledger.reconciliation.transit_unexplained",
		metric.WithDescription("Balance of the transit account that no saga in flight explains, in minor units"),
	)
	if err != nil {
		return count, unregister, err
	}

	inFlightSagas, err := meter.Int64ObservableGauge("ledger.reconciliation.in_flight_sagas",
		metric.WithDescription("Sagas debited and not yet credited or reversed"),
		metric.WithUnit("{saga}"),
	)
	if err != nil {
		return count, unregister, err
	}

	stuckSagas, err := meter.Int64ObservableGauge("ledger.reconciliation.stuck_sagas",
		metric.WithDescription("Sagas in flight for longer than the grace period"),
		metric.WithUnit("{saga}"),
	)
	if err != nil {
		return count, unregister, err
	}

	registration, err := meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		report := r.lastReport()
		if report == nil {
			return nil
		}

		for _, books := range report.Books {
			currency := metric.WithAttributes(attribute.String(currencyAttribute, books.Currency))

			observer.ObserveInt64(postingsSum, books.PostingsSum, currency)
			observer.ObserveInt64(transitUnexplained, books.UnexplainedTransit(), currency)
			observer.ObserveInt64(inFlightSagas, books.InFlightSagas, currency)
			observer.ObserveInt64(stuckSagas, books.StuckSagas, currency)
		}

		return nil
	}, postingsSum, transitUnexplained, inFlightSagas, stuckSagas)
	if err != nil {
		return count, unregister, err
	}

	count = func(ctx context.Context, outcome string) {
		runs.Add(ctx, 1, metric.WithAttributes(attribute.String(outcomeAttribute, outcome)))
	}
	unregister = func() { _ = registration.Unregister() }

	return count, unregister, nil
}
