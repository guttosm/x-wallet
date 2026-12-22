package logger_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// decode parses the single JSON record written to the buffer.
func decode(t *testing.T, buffer *bytes.Buffer) map[string]any {
	t.Helper()

	var record map[string]any
	require.NoError(t, json.Unmarshal(buffer.Bytes(), &record), "Log output is not one JSON object: %s", buffer.String())

	return record
}

func contextWithTrace(t *testing.T, traceID string) context.Context {
	t.Helper()

	id, err := trace.TraceIDFromHex(traceID)
	require.NoError(t, err)

	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	require.NoError(t, err)

	span := trace.NewSpanContext(trace.SpanContextConfig{TraceID: id, SpanID: spanID})

	return trace.ContextWithSpanContext(context.Background(), span)
}

func TestNew_WritesJSONWithService(t *testing.T) {
	t.Parallel()

	var buffer bytes.Buffer
	log := logger.New(&buffer, "transfer-service")

	log.Info("Server running", "port", "8080")

	record := decode(t, &buffer)
	assert.Equal(t, "INFO", record["level"])
	assert.Equal(t, "Server running", record["msg"])
	assert.Equal(t, "transfer-service", record["service"])
	assert.Equal(t, "8080", record["port"])
	assert.Contains(t, record, "time")
}

func TestNew_IdentifiersFromContext(t *testing.T) {
	t.Parallel()

	// An identifier left empty is not in the context, and must not be in the record
	tests := []struct {
		name          string
		traceID       string
		spanID        string
		ddTraceID     string
		ddSpanID      string
		correlationID string
		sagaID        string
	}{
		{name: "context without identifiers omits the fields"},
		{
			name:    "adds the identifiers of the context",
			traceID: "4bf92f3577b34da6a3ce929d0e0e4736",
			spanID:  "00f067aa0ba902b7",
			// Datadog reads the lower 64 bits of each id in decimal
			ddTraceID:     "11803532876627986230",
			ddSpanID:      "67667974448284343",
			correlationID: "req-123",
			sagaID:        "saga-456",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buffer bytes.Buffer
			log := logger.New(&buffer, "ledger-service")

			ctx := context.Background()
			if tt.traceID != "" {
				ctx = contextWithTrace(t, tt.traceID)
			}
			if tt.correlationID != "" {
				ctx = logger.WithCorrelationID(ctx, tt.correlationID)
			}
			if tt.sagaID != "" {
				ctx = logger.WithSagaID(ctx, tt.sagaID)
			}

			log.WarnContext(ctx, "Insufficient funds", "account_id", "acc-001")

			record := decode(t, &buffer)
			assert.Equal(t, "ledger-service", record["service"])
			assert.Equal(t, "acc-001", record["account_id"])

			identifiers := map[string]string{
				logger.TraceIDKey:        tt.traceID,
				logger.SpanIDKey:         tt.spanID,
				logger.DatadogTraceIDKey: tt.ddTraceID,
				logger.DatadogSpanIDKey:  tt.ddSpanID,
				logger.CorrelationIDKey:  tt.correlationID,
				logger.SagaIDKey:         tt.sagaID,
			}
			for key, expected := range identifiers {
				if expected == "" {
					assert.NotContains(t, record, key)
					continue
				}

				assert.Equal(t, expected, record[key])
			}
		})
	}
}

func TestNew_DerivedLoggersKeepTheIdentifiers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		derive func(log *slog.Logger) *slog.Logger
	}{
		{name: "With", derive: func(log *slog.Logger) *slog.Logger { return log.With("component", "relay") }},
		{name: "WithGroup", derive: func(log *slog.Logger) *slog.Logger { return log.WithGroup("request") }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buffer bytes.Buffer
			log := tt.derive(logger.New(&buffer, "fraud-service"))

			log.InfoContext(logger.WithCorrelationID(context.Background(), "req-123"), "Derived")

			assert.Contains(t, buffer.String(), `"correlation_id":"req-123"`)
			assert.Contains(t, buffer.String(), `"service":"fraud-service"`)
		})
	}
}

//nolint:paralleltest // replaces the default logger of the process, which the tests share
func TestSetup_ReplacesTheDefaultLogger(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	logger.Setup("transfer-service")

	assert.NotSame(t, previous, slog.Default())
}

func TestContext_RoundTrip(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	assert.Empty(t, logger.CorrelationID(ctx))
	assert.Empty(t, logger.SagaID(ctx))

	ctx = logger.WithSagaID(logger.WithCorrelationID(ctx, "req-123"), "saga-456")

	assert.Equal(t, "req-123", logger.CorrelationID(ctx))
	assert.Equal(t, "saga-456", logger.SagaID(ctx))
}

func TestNew_Level(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts []logger.Option
		// written is the levels that reach the output, of the four that are logged.
		written []string
	}{
		{name: "info by default", written: []string{"INFO", "WARN", "ERROR"}},
		{name: "debug", opts: []logger.Option{logger.WithLevel(slog.LevelDebug)}, written: []string{"DEBUG", "INFO", "WARN", "ERROR"}},
		{name: "info", opts: []logger.Option{logger.WithLevel(slog.LevelInfo)}, written: []string{"INFO", "WARN", "ERROR"}},
		{name: "warn", opts: []logger.Option{logger.WithLevel(slog.LevelWarn)}, written: []string{"WARN", "ERROR"}},
		{name: "error", opts: []logger.Option{logger.WithLevel(slog.LevelError)}, written: []string{"ERROR"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buffer bytes.Buffer
			log := logger.New(&buffer, "transfer-service", tt.opts...)

			log.Debug("debug")
			log.Info("info")
			log.Warn("warn")
			log.Error("error")

			var written []string

			decoder := json.NewDecoder(&buffer)
			for decoder.More() {
				var record map[string]any
				require.NoError(t, decoder.Decode(&record))

				level, _ := record["level"].(string)
				written = append(written, level)
			}

			assert.Equal(t, tt.written, written)
		})
	}
}

// The level also holds for the loggers derived from the one that was built.
func TestNew_LevelOnDerivedLoggers(t *testing.T) {
	t.Parallel()

	var buffer bytes.Buffer
	log := logger.New(&buffer, "transfer-service", logger.WithLevel(slog.LevelWarn)).With("component", "relay")

	log.Info("dropped")
	assert.Empty(t, buffer.String())

	log.Warn("kept")
	assert.Contains(t, buffer.String(), `"msg":"kept"`)
}

func TestParseLevel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		value    string
		expected slog.Level
		wantErr  bool
	}{
		{name: "not set is info", value: "", expected: slog.LevelInfo},
		{name: "debug", value: "debug", expected: slog.LevelDebug},
		{name: "info", value: "info", expected: slog.LevelInfo},
		{name: "warn", value: "warn", expected: slog.LevelWarn},
		{name: "error", value: "error", expected: slog.LevelError},
		{name: "upper case", value: "DEBUG", expected: slog.LevelDebug},
		{name: "spaces around", value: " warn ", expected: slog.LevelWarn},
		{name: "not a level", value: "verbose", wantErr: true},
		{name: "the long name of warn", value: "warning", wantErr: true},
		{name: "a number", value: "4", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			level, err := logger.ParseLevel(tt.value)

			if tt.wantErr {
				require.ErrorIs(t, err, logger.ErrInvalidLevel)
				assert.Contains(t, err.Error(), tt.value, "The error names the value that was refused")
				assert.Contains(t, err.Error(), "debug, info, warn or error")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expected, level)
		})
	}
}

//nolint:paralleltest // replaces the default logger of the process, which the tests share
func TestSetup_WithLevel(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	logger.Setup("transfer-service", logger.WithLevel(slog.LevelError))

	assert.False(t, slog.Default().Enabled(context.Background(), slog.LevelWarn))
	assert.True(t, slog.Default().Enabled(context.Background(), slog.LevelError))
}
