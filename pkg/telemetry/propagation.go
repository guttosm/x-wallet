package telemetry

import (
	"context"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// Inject writes the trace context of ctx into message headers.
//
//   - Writes the W3C traceparent, and tracestate and baggage when there are any, with the
//     propagator Setup installs. A context with no span writes nothing.
//   - Writes the correlation_id of ctx, unless the headers already carry one: the one of the event,
//     set by its producer, is the one that counts.
//   - headers: the headers of the message. They are changed in place, and must not be nil.
func Inject(ctx context.Context, headers map[string]string) {
	otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(headers))

	if _, set := headers[events.HeaderCorrelationID]; set {
		return
	}

	if id := logger.CorrelationID(ctx); id != "" {
		headers[events.HeaderCorrelationID] = id
	}
}

// Extract reads the trace context and the correlation_id of message headers into ctx.
//
//   - headers: the headers of the message. Nil is allowed.
func Extract(ctx context.Context, headers map[string]string) context.Context {
	if len(headers) == 0 {
		return ctx
	}

	ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(headers))

	if id := headers[events.HeaderCorrelationID]; id != "" {
		ctx = logger.WithCorrelationID(ctx, id)
	}

	return ctx
}
