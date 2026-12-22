// Package logger configures the structured logger shared by every service.
package logger

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/trace"
)

// Option changes how a logger is built. See WithLevel and WithDeployment.
type Option func(*options)

// options is what the Option values add up to.
type options struct {
	level      slog.Leveler
	deployment Deployment
}

// WithLevel sets the lowest level a logger writes.
//
//   - level: the level, usually read from LOG_LEVEL with ParseLevel. Records below it are dropped.
//
// It returns the option, for Setup and New. Without it a logger writes info and above.
func WithLevel(level slog.Leveler) Option {
	return func(o *options) { o.level = level }
}

// WithDeployment sets the environment and the version every record names.
//
// It returns the option, for New. Without it they are "local" and "dev"; Setup reads them from the
// environment.
func WithDeployment(deployment Deployment) Option {
	return func(o *options) { o.deployment = deployment }
}

// ErrInvalidLevel is returned for a log level that is not one of debug, info, warn and error.
var ErrInvalidLevel = errors.New("invalid log level")

// ParseLevel reads a log level from its name, as set in LOG_LEVEL.
//
//   - name: one of debug, info, warn and error, in any case. Empty means info.
//
// The error is ErrInvalidLevel, naming the value and the ones accepted, if the name is not a level.
func ParseLevel(name string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}

	return slog.LevelInfo, fmt.Errorf("%w: %q (use debug, info, warn or error)", ErrInvalidLevel, name)
}

// Setup installs the JSON logger of a service as the slog default.
//
// The env and the version of its records come from OTEL_RESOURCE_ATTRIBUTES, see ParseDeployment.
func Setup(service string, opts ...Option) {
	opts = append([]Option{WithDeployment(deploymentFromEnv())}, opts...)

	slog.SetDefault(New(os.Stdout, service, opts...))
}

// New creates a JSON logger that writes to w.
//
//   - Every record carries `service`, `env` and `version`.
//   - Records below the level are dropped. The level is info, unless WithLevel sets another.
//   - Records logged with a context (slog.InfoContext and friends) also carry `trace_id`,
//     `correlation_id` and `saga_id`, when the context has them.
//   - An attribute whose name says it is a secret or personal data is written as Redacted, and an
//     error without the values its text may quote. See Cause.
func New(w io.Writer, service string, opts ...Option) *slog.Logger {
	settings := options{level: slog.LevelInfo, deployment: ParseDeployment("")}
	for _, opt := range opts {
		opt(&settings)
	}

	handler := &contextHandler{Handler: slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       settings.level,
		ReplaceAttr: guard,
	})}

	return slog.New(handler).With(
		ServiceKey, service,
		EnvKey, settings.deployment.Env,
		VersionKey, settings.deployment.Version,
	)
}

// contextHandler adds the identifiers found in the context to each record.
type contextHandler struct {
	slog.Handler
}

// Handle adds trace_id, correlation_id and saga_id to the record before writing it.
func (h *contextHandler) Handle(ctx context.Context, record slog.Record) error {
	// The trace is read from the OpenTelemetry span, so nothing has to be copied by hand
	if span := trace.SpanContextFromContext(ctx); span.HasTraceID() {
		traceID, spanID := span.TraceID(), span.SpanID()

		record.AddAttrs(
			slog.String(TraceIDKey, traceID.String()),
			slog.String(SpanIDKey, spanID.String()),
			// Datadog links a log to its trace by the lower 64 bits of the OpenTelemetry ids, in decimal
			slog.String(DatadogTraceIDKey, strconv.FormatUint(binary.BigEndian.Uint64(traceID[8:]), 10)),
			slog.String(DatadogSpanIDKey, strconv.FormatUint(binary.BigEndian.Uint64(spanID[:]), 10)),
		)
	}

	if id := CorrelationID(ctx); id != "" {
		record.AddAttrs(slog.String(CorrelationIDKey, id))
	}

	if id := SagaID(ctx); id != "" {
		record.AddAttrs(slog.String(SagaIDKey, id))
	}

	return h.Handler.Handle(ctx, record)
}

// WithAttrs keeps the context handling on loggers derived with With.
func (h *contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &contextHandler{Handler: h.Handler.WithAttrs(attrs)}
}

// WithGroup keeps the context handling on loggers derived with WithGroup.
func (h *contextHandler) WithGroup(name string) slog.Handler {
	return &contextHandler{Handler: h.Handler.WithGroup(name)}
}
