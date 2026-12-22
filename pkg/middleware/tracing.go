package middleware

import (
	"slices"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.opentelemetry.io/otel/trace"
)

// TraceIDHeader is the response header that names the trace of the request.
const TraceIDHeader = "X-Trace-ID"

// Tracing starts a server span for each request and records the HTTP metrics.
//
//   - Continues the trace of a W3C traceparent header when the caller sends one, and starts a new
//     trace otherwise. The span is named after the route, e.g. "POST /transfers".
//   - Records http.server.request.duration per route and status, the RED metrics of the dashboards.
//   - Uses the providers telemetry.Setup installed. When nothing is exported the span still gives the
//     request its trace id, and no metric is recorded.
//
// Register it first, so the span covers every other middleware.
func Tracing(skipped ...string) gin.HandlerFunc {
	return otelgin.Middleware(telemetry.ServiceName(),
		otelgin.WithGinFilter(func(c *gin.Context) bool {
			return !slices.Contains(skipped, c.Request.URL.Path)
		}),
	)
}

// TraceID answers every traced request with the id of its trace in the X-Trace-ID header, so a
// client that reports a problem can name the trace to look up.
//
// Register it after Tracing.
func TraceID() gin.HandlerFunc {
	return func(c *gin.Context) {
		if span := trace.SpanContextFromContext(c.Request.Context()); span.HasTraceID() {
			c.Header(TraceIDHeader, span.TraceID().String())
		}

		c.Next()
	}
}
