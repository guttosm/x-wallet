package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// TestTracing records the spans of a router with the two tracing middlewares, as the services
// register them.
//
//nolint:paralleltest // installs a recording tracer provider and the propagator, which the process shares
func TestTracing(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

	previousProvider, previousPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
	})

	router := gin.New()
	router.Use(middleware.Tracing("/healthz", "/readyz"), middleware.TraceID())
	router.GET("/healthz", func(c *gin.Context) { c.Status(http.StatusOK) })
	router.GET("/transfers/:id", func(c *gin.Context) { c.Status(http.StatusOK) })

	const callerTrace = "4bf92f3577b34da6a3ce929d0e0e4736"

	tests := []struct {
		name        string
		path        string
		traceparent string
		wantSpan    string
		wantTrace   string // empty: any new trace
	}{
		{name: "a probe is not traced", path: "/healthz"},
		{name: "a route starts a trace named after it", path: "/transfers/abc", wantSpan: "GET /transfers/:id"},
		{
			name:        "a caller's traceparent is continued",
			path:        "/transfers/abc",
			traceparent: "00-" + callerTrace + "-00f067aa0ba902b7-01",
			wantSpan:    "GET /transfers/:id",
			wantTrace:   callerTrace,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(recorder.Ended())

			request := httptest.NewRequest(http.MethodGet, tt.path, nil)
			if tt.traceparent != "" {
				request.Header.Set("traceparent", tt.traceparent)
			}

			response := httptest.NewRecorder()
			router.ServeHTTP(response, request)

			ended := recorder.Ended()[before:]

			if tt.wantSpan == "" {
				assert.Empty(t, ended)
				assert.Empty(t, response.Header().Get(middleware.TraceIDHeader), "An untraced request names no trace")

				return
			}

			require.Len(t, ended, 1)
			assert.Equal(t, tt.wantSpan, ended[0].Name())
			assert.Equal(t, trace.SpanKindServer, ended[0].SpanKind())
			assert.Equal(t, ended[0].SpanContext().TraceID().String(), response.Header().Get(middleware.TraceIDHeader),
				"The response names the trace of the request")

			if tt.wantTrace != "" {
				assert.Equal(t, tt.wantTrace, ended[0].SpanContext().TraceID().String())
			}
		})
	}
}
