package database

import (
	"context"
	"errors"
	"strings"

	"github.com/guttosm/x-wallet/pkg/telemetry"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
	"go.opentelemetry.io/otel/trace"
)

// querySpanKey marks a context whose query this tracer started a span for.
type querySpanKey struct{}

// queryTracer reports the SQL statements of a pool as spans.
//
// Only statements that run inside a trace get a span: the ones of an HTTP request or of an event
// being handled. The background loops, such as the outbox relay polling every 250 ms and the
// reconciliation job, run outside any trace and are left out, or every service would send a
// trace of one span several times a second.
type queryTracer struct {
	database string

	// provider is where the spans go. Nil is the global provider telemetry.Setup installs.
	provider trace.TracerProvider
}

var _ pgx.QueryTracer = (*queryTracer)(nil)

// TraceQueryStart starts a client span for the statement, as the child of the span in ctx.
func (q *queryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ctx
	}

	operation := operationOf(data.SQL)

	ctx, span := q.tracer().Start(ctx, "postgresql "+operation,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			semconv.DBSystemNamePostgreSQL,
			// The key older Datadog and OpenTelemetry versions read, to type the span as SQL
			attribute.String("db.system", "postgresql"),
			semconv.DBNamespace(q.database),
			semconv.DBOperationName(operation),
			// The statement only: the arguments are bound apart, so no value of a row is reported
			semconv.DBQueryText(strings.TrimSpace(data.SQL)),
		),
	)

	return context.WithValue(ctx, querySpanKey{}, span)
}

// TraceQueryEnd ends the span of the statement, if one was started.
func (q *queryTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	span, ok := ctx.Value(querySpanKey{}).(trace.Span)
	if !ok {
		return
	}

	// No rows is an answer, not a failure of the statement
	if data.Err != nil && !errors.Is(data.Err, pgx.ErrNoRows) {
		span.RecordError(data.Err)
		span.SetStatus(codes.Error, "statement failed")
	}

	span.End()
}

// tracer returns the tracer of the spans.
func (q *queryTracer) tracer() trace.Tracer {
	if q.provider != nil {
		return q.provider.Tracer(telemetry.InstrumentationName)
	}

	return otel.Tracer(telemetry.InstrumentationName)
}

// operationOf returns the first keyword of a statement in upper case, such as SELECT, skipping
// the lines that are comments, or QUERY when there is none.
func operationOf(sql string) string {
	for line := range strings.Lines(sql) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}

		return strings.ToUpper(strings.Fields(line)[0])
	}

	return "QUERY"
}
