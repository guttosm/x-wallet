package app

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// registerQueueGauge reports the e-mails by status (notification.emails), so the ones SENDING for
// long, which a crash leaves unsent, are seen.
func registerQueueGauge(pool *pgxpool.Pool) (func(), error) {
	meter := otel.Meter("github.com/guttosm/x-wallet/services/notification-service")

	gauge, err := meter.Int64ObservableGauge("notification.emails",
		metric.WithDescription("E-mails by status: PENDING, SENDING (claimed, not confirmed), SENT, FAILED"),
		metric.WithUnit("{email}"))
	if err != nil {
		return nil, err
	}

	registration, err := meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		rows, err := pool.Query(ctx, "SELECT status, count(*) FROM emails GROUP BY status")
		if err != nil {
			return nil
		}

		var (
			status string
			count  int64
		)

		_, _ = pgx.ForEachRow(rows, []any{&status, &count}, func() error {
			observer.ObserveInt64(gauge, count, metric.WithAttributes(attribute.String("status", status)))
			return nil
		})

		return nil
	}, gauge)
	if err != nil {
		return nil, err
	}

	return func() { _ = registration.Unregister() }, nil
}
