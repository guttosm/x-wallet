package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/telemetry"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
	"go.opentelemetry.io/otel/trace"
)

const (
	// batchSize is how many events are published in one transaction.
	batchSize = 100

	// pollInterval is how long the relay waits before looking again when nothing was pending.
	//
	// An event stored by this process does not wait for it: its commit wakes the relay. The poll is
	// for the events no commit here announced, such as the ones of a replica that died.
	pollInterval = 250 * time.Millisecond

	// markTimeout bounds how long a published batch waits to be marked as published.
	markTimeout = 10 * time.Second

	meterName = "github.com/guttosm/x-wallet/pkg/outbox"
)

// Only the oldest pending event of each aggregate is eligible. While a replica holds it,
// the following events of that aggregate are left alone, so they are never published
// ahead of it. Rows locked by another replica are skipped instead of waited for.
const selectPending = `
SELECT id, aggregate_type, aggregate_id, payload, headers
FROM outbox AS o
WHERE published_at IS NULL
  AND NOT EXISTS (
      SELECT 1
      FROM outbox AS earlier
      WHERE earlier.published_at IS NULL
        AND earlier.aggregate_type = o.aggregate_type
        AND earlier.aggregate_id = o.aggregate_id
        AND (earlier.created_at, earlier.id) < (o.created_at, o.id)
  )
ORDER BY created_at, id
LIMIT $1
FOR UPDATE OF o SKIP LOCKED`

const markPublished = `UPDATE outbox SET published_at = clock_timestamp() WHERE id = ANY($1)`

const selectLag = `
SELECT count(*), COALESCE(EXTRACT(EPOCH FROM clock_timestamp() - min(created_at)), 0)::float8
FROM outbox
WHERE published_at IS NULL`

// Relay publishes the events stored in the outbox to the broker.
type Relay struct {
	// The database that holds the outbox table.
	pool *pgxpool.Pool
	// Where the events are published.
	publisher messaging.Publisher
}

// NewRelay creates a new instance of Relay.
//
// It returns the outbox relay. Nothing runs until Start is called.
func NewRelay(pool *pgxpool.Pool, publisher messaging.Publisher) *Relay {
	return &Relay{pool: pool, publisher: publisher}
}

// Start runs the relay in the background.
//
//   - Publishes the pending events in batches. When there is none it waits for the next commit that
//     stores one in this process, and polls the outbox for the others.
//   - A failure, such as the broker being down, is logged and tried again. Events pile up in the
//     outbox meanwhile and are published once the broker is back.
//   - Reports the metrics outbox.pending and outbox.lag.
//   - Several replicas can run at the same time. They share the pending events.
//
// The returned function stops the relay and waits for the batch in progress to end.
func (r *Relay) Start() (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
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

// run publishes pending events until the context is cancelled.
func (r *Relay) run(ctx context.Context) {
	registration, err := r.registerMetrics()
	if err != nil {
		slog.ErrorContext(ctx, "Outbox metrics unavailable", "error", err)
	} else {
		defer func() { _ = registration.Unregister() }()
	}

	wake, stopListening := committed.listen()
	defer stopListening()

	for {
		published, err := r.PublishPending(ctx)
		if ctx.Err() != nil {
			return
		}

		if err != nil {
			slog.ErrorContext(ctx, "Outbox relay failed", "error", err)
		}

		// A published batch may have made the next events of its aggregates eligible
		if err == nil && published > 0 {
			continue
		}

		// After a failure only the pause counts, or every commit would hurry a broker that is down
		signals := wake
		if err != nil {
			signals = nil
		}

		select {
		case <-ctx.Done():
			return
		case <-signals:
		case <-time.After(pollInterval):
		}
	}
}

// PublishPending publishes one batch of pending events.
//
//   - Locks the batch, publishes it and marks it as published in a single transaction.
//   - Events of the same aggregate are published in the order they were stored.
//   - Only the events the broker confirmed are marked. The ones that failed stay pending and are
//     published again later, holding back the next events of their aggregates.
//   - Events that reached the broker are marked even if ctx is cancelled meanwhile.
//   - An event can reach the broker more than once, when it is published and the relay dies before
//     marking it. It never goes unpublished.
//
// It fails if the batch could not be read or marked, or if any event was not published.
func (r *Relay) PublishPending(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to begin outbox transaction: %w", err)
	}
	// Releases the locks when the batch fails. It does nothing after a commit
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	ids, messages, err := selectBatch(ctx, tx)
	if err != nil {
		return 0, err
	}

	if len(messages) == 0 {
		return 0, nil
	}

	spans := startPublishSpans(ctx, ids, messages)

	publishErr := r.publisher.Publish(ctx, messages...)
	if publishErr != nil {
		publishErr = fmt.Errorf("failed to publish outbox events: %w", publishErr)
	}

	endPublishSpans(spans, publishErr)

	ids = confirmed(ids, publishErr)
	if len(ids) == 0 {
		return 0, publishErr
	}

	// The events are on the broker by now. A relay that is stopped at this point still
	// marks them, otherwise every shutdown would publish its last batch twice
	markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), markTimeout)
	defer cancel()

	if _, err := tx.Exec(markCtx, markPublished, ids); err != nil {
		return 0, fmt.Errorf("failed to mark outbox events as published: %w", err)
	}

	if err := tx.Commit(markCtx); err != nil {
		return 0, fmt.Errorf("failed to commit outbox transaction: %w", err)
	}

	return len(ids), publishErr
}

// startPublishSpans starts one producer span per message, as the child of the span that stored
// the event, and puts the new span in the headers, so the consumers continue the trace from the
// moment the event was published. An event stored with no trace context starts
// a trace of its own.
func startPublishSpans(ctx context.Context, ids []string, messages []messaging.Message) []trace.Span {
	tracer := otel.Tracer(telemetry.InstrumentationName)
	spans := make([]trace.Span, len(messages))

	for i := range messages {
		if messages[i].Headers == nil {
			messages[i].Headers = map[string]string{}
		}

		spanCtx, span := tracer.Start(telemetry.Extract(ctx, messages[i].Headers), "publish "+messages[i].Topic,
			trace.WithSpanKind(trace.SpanKindProducer),
			trace.WithAttributes(
				semconv.MessagingSystemKafka,
				semconv.MessagingOperationTypeSend,
				semconv.MessagingDestinationName(messages[i].Topic),
				semconv.MessagingMessageID(messages[i].Headers[events.HeaderEventID]),
				attribute.String("messaging.event_type", messages[i].Headers[events.HeaderEventType]),
				attribute.String("outbox.id", ids[i]),
			),
		)

		telemetry.Inject(spanCtx, messages[i].Headers)
		spans[i] = span
	}

	return spans
}

// endPublishSpans ends the producer spans, marking the ones whose message the broker did not take.
func endPublishSpans(spans []trace.Span, publishErr error) {
	var partial *messaging.PublishError

	isPartial := errors.As(publishErr, &partial)

	for position, span := range spans {
		switch {
		case publishErr == nil:
		case isPartial:
			if err, failed := partial.Failed[position]; failed {
				span.RecordError(err)
				span.SetStatus(codes.Error, "not published")
			}
		default:
			span.RecordError(publishErr)
			span.SetStatus(codes.Error, "not published")
		}

		span.End()
	}
}

// confirmed returns the events the broker accepted, given the outcome of publishing the batch.
func confirmed(ids []string, publishErr error) []string {
	if publishErr == nil {
		return ids
	}

	// Without the outcome of each message, none is known to have been published
	var partial *messaging.PublishError
	if !errors.As(publishErr, &partial) {
		return nil
	}

	accepted := make([]string, 0, len(ids))
	for position, id := range ids {
		if _, failed := partial.Failed[position]; !failed {
			accepted = append(accepted, id)
		}
	}

	return accepted
}

// selectBatch locks the next pending events and converts them into messages.
func selectBatch(ctx context.Context, tx pgx.Tx) ([]string, []messaging.Message, error) {
	rows, err := tx.Query(ctx, selectPending, batchSize)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read outbox events: %w", err)
	}
	defer rows.Close()

	var (
		ids      []string
		messages []messaging.Message
	)

	for rows.Next() {
		var (
			id            string
			aggregateType string
			message       messaging.Message
		)

		if err := rows.Scan(&id, &aggregateType, &message.Key, &message.Value, &message.Headers); err != nil {
			return nil, nil, fmt.Errorf("failed to read outbox event: %w", err)
		}
		message.Topic = events.Topic(aggregateType)

		ids = append(ids, id)
		messages = append(messages, message)
	}

	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("failed to read outbox events: %w", err)
	}

	return ids, messages, nil
}

// registerMetrics reports how far behind the relay is, each time the metrics are collected.
func (r *Relay) registerMetrics() (metric.Registration, error) {
	meter := otel.Meter(meterName)

	pending, err := meter.Int64ObservableGauge("outbox.pending",
		metric.WithDescription("Events stored in the outbox and not published yet"),
		metric.WithUnit("{event}"),
	)
	if err != nil {
		return nil, err
	}

	lag, err := meter.Float64ObservableGauge("outbox.lag",
		metric.WithDescription("Age of the oldest event not published yet"),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, err
	}

	return meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		var (
			count int64
			age   float64
		)

		if err := r.pool.QueryRow(ctx, selectLag).Scan(&count, &age); err != nil {
			return fmt.Errorf("failed to measure outbox lag: %w", err)
		}

		observer.ObserveInt64(pending, count)
		observer.ObserveFloat64(lag, age)

		return nil
	}, pending, lag)
}
