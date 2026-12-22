package telemetry_test

import (
	"context"
	"testing"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	traceHex = "4bf92f3577b34da6a3ce929d0e0e4736"
	spanHex  = "00f067aa0ba902b7"

	// traceparent is the W3C header of traceHex and spanHex, sampled.
	traceparent = "00-" + traceHex + "-" + spanHex + "-01"
)

// spanContext is a remote span, as a message or a request would bring it.
func spanContext(t *testing.T) context.Context {
	t.Helper()

	traceID, err := trace.TraceIDFromHex(traceHex)
	require.NoError(t, err)

	spanID, err := trace.SpanIDFromHex(spanHex)
	require.NoError(t, err)

	return trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	}))
}

// The tests share the global propagator, which is what Inject and Extract use: TestMain installs
// the one Setup installs, so the tests can run in parallel.
func TestMain(m *testing.M) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))

	m.Run()
}

func TestSetup_WithoutAnExport(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
	}{
		{name: "no endpoint", env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": ""}},
		{name: "SDK disabled", env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://localhost:4317", "OTEL_SDK_DISABLED": "true"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previous, meters := otel.GetTracerProvider(), otel.GetMeterProvider()
			t.Cleanup(func() { otel.SetTracerProvider(previous) })

			for name, value := range tt.env {
				t.Setenv(name, value)
			}

			shutdown, err := telemetry.Setup(context.Background(), "transfer-service")

			require.NoError(t, err)
			require.NoError(t, shutdown(context.Background()))
			assert.Equal(t, "transfer-service", telemetry.ServiceName())
			assert.Equal(t, meters, otel.GetMeterProvider(), "The metrics stay off")

			// A trace that starts here has an id, and the next service continues it
			ctx, span := otel.Tracer("test").Start(context.Background(), "request")
			require.True(t, span.SpanContext().IsValid())

			headers := map[string]string{}
			telemetry.Inject(ctx, headers)
			next := trace.SpanContextFromContext(telemetry.Extract(context.Background(), headers))
			assert.Equal(t, span.SpanContext().TraceID(), next.TraceID())
			assert.Equal(t, span.SpanContext().SpanID(), next.SpanID())

			// And one that comes in goes on
			_, child := otel.Tracer("test").Start(spanContext(t), "request")
			assert.Equal(t, traceHex, child.SpanContext().TraceID().String())
			assert.NotEqual(t, spanHex, child.SpanContext().SpanID().String())
		})
	}
}

func TestInject(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		ctx     func(t *testing.T) context.Context
		headers map[string]string
		want    map[string]string
	}{
		{
			name:    "no span and no correlation id writes nothing",
			ctx:     func(*testing.T) context.Context { return context.Background() },
			headers: map[string]string{},
			want:    map[string]string{},
		},
		{
			name:    "a span writes its traceparent",
			ctx:     spanContext,
			headers: map[string]string{},
			want:    map[string]string{"traceparent": traceparent},
		},
		{
			name: "the correlation id of the context is written",
			ctx: func(t *testing.T) context.Context {
				return logger.WithCorrelationID(spanContext(t), "req-123")
			},
			headers: map[string]string{},
			want:    map[string]string{"traceparent": traceparent, events.HeaderCorrelationID: "req-123"},
		},
		{
			name: "the correlation id of the event wins over the one of the context",
			ctx: func(*testing.T) context.Context {
				return logger.WithCorrelationID(context.Background(), "req-of-the-consumer")
			},
			headers: map[string]string{events.HeaderCorrelationID: "req-of-the-event"},
			want:    map[string]string{events.HeaderCorrelationID: "req-of-the-event"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			telemetry.Inject(tt.ctx(t), tt.headers)

			assert.Equal(t, tt.want, tt.headers)
		})
	}
}

func TestExtract(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		headers           map[string]string
		wantTrace         string
		wantCorrelationID string
	}{
		{name: "nil headers leave the context as it is"},
		{name: "headers without a trace leave the context as it is", headers: map[string]string{"event_id": "e-1"}},
		{
			name:      "a traceparent becomes the remote parent",
			headers:   map[string]string{"traceparent": traceparent},
			wantTrace: traceHex,
		},
		{
			name:              "the correlation id goes to the logs",
			headers:           map[string]string{"traceparent": traceparent, events.HeaderCorrelationID: "req-123"},
			wantTrace:         traceHex,
			wantCorrelationID: "req-123",
		},
		{
			name:    "a malformed traceparent is ignored",
			headers: map[string]string{"traceparent": "00-not-a-trace-01"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := telemetry.Extract(context.Background(), tt.headers)

			span := trace.SpanContextFromContext(ctx)
			if tt.wantTrace == "" {
				assert.False(t, span.IsValid())
			} else {
				assert.Equal(t, tt.wantTrace, span.TraceID().String())
				assert.Equal(t, spanHex, span.SpanID().String())
				assert.True(t, span.IsRemote())
			}

			assert.Equal(t, tt.wantCorrelationID, logger.CorrelationID(ctx))
		})
	}
}

// A context that went through Inject and Extract names the same span: what a consumer continues
// is what the producer stored.
func TestInjectExtract_RoundTrip(t *testing.T) {
	t.Parallel()

	headers := map[string]string{}
	telemetry.Inject(logger.WithCorrelationID(spanContext(t), "req-9"), headers)

	ctx := telemetry.Extract(context.Background(), headers)

	assert.Equal(t, traceHex, trace.SpanContextFromContext(ctx).TraceID().String())
	assert.Equal(t, "req-9", logger.CorrelationID(ctx))
}
