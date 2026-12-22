package logger_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// captureLogs replaces the default logger by one that writes to a buffer for the duration of the test.
// The default logger belongs to the process, so a test that captures it cannot run in parallel.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	var buffer bytes.Buffer
	slog.SetDefault(logger.New(&buffer, "test-service"))

	return &buffer
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestDecision(t *testing.T) {
	tests := []struct {
		name        string
		outcome     logger.Outcome
		reason      string
		wantMessage string
	}{
		{name: "with a reason", outcome: logger.Failure, reason: "daily_limit", wantMessage: "fraud.decision failure (daily_limit)"},
		{name: "without a reason", outcome: logger.Success, wantMessage: "fraud.decision success"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buffer := captureLogs(t)
			ctx := logger.WithSagaID(context.Background(), "saga-1")

			logger.Decision(ctx, "fraud.decision", tt.outcome, tt.reason,
				slog.String(logger.TransferIDKey, "t-1"),
				slog.String(logger.AmountBandKey, logger.AmountBand(150_00)))

			record := decode(t, buffer)
			assert.Equal(t, "INFO", record["level"])
			assert.Equal(t, tt.wantMessage, record["msg"])
			assert.Equal(t, "fraud.decision", record[logger.EventNameKey])
			assert.Equal(t, string(tt.outcome), record[logger.EventOutcomeKey])
			assert.Equal(t, "t-1", record[logger.TransferIDKey])
			assert.Equal(t, "100_to_1k", record[logger.AmountBandKey])
			assert.Equal(t, "saga-1", record[logger.SagaIDKey])

			if tt.reason == "" {
				assert.NotContains(t, record, logger.EventReasonKey)
			} else {
				assert.Equal(t, tt.reason, record[logger.EventReasonKey])
			}
		})
	}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestDecision_WaitsForTheCommit(t *testing.T) {
	buffer := captureLogs(t)

	// Rolled back: the hooks never run
	rolledBack, _ := aftercommit.With(context.Background())
	logger.Decision(rolledBack, "ledger.posted", logger.Success, "")
	assert.Empty(t, buffer.String())

	// Committed: the line has the ids of the decision, not the ones of the commit
	committed, runHooks := aftercommit.With(context.Background())
	logger.Decision(logger.WithSagaID(committed, "saga-1"), "ledger.posted", logger.Success, "")
	assert.Empty(t, buffer.String())

	runHooks(context.Background())
	assert.Equal(t, "saga-1", decode(t, buffer)[logger.SagaIDKey])
}

// timeoutError is a network error that says it is a timeout.
type timeoutError struct{}

func (timeoutError) Error() string { return "i/o timeout" }
func (timeoutError) Timeout() bool { return true }

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestDependencyFailure(t *testing.T) {
	tests := []struct {
		name string
		kind logger.DependencyKind
		err  error
		want string
	}{
		{name: "deadline", err: fmt.Errorf("create: %w", context.DeadlineExceeded), want: "timeout"},
		{name: "network timeout", err: &net.OpError{Op: "read", Err: timeoutError{}}, want: "timeout"},
		{name: "connection refused", err: &net.OpError{Op: "dial", Err: errors.New("refused")}, want: "unavailable"},
		{name: "unknown host", err: &net.DNSError{Name: "keycloak"}, want: "unavailable"},
		{name: "closed connection", err: fmt.Errorf("read: %w", io.ErrUnexpectedEOF), want: "unavailable"},
		{name: "anything else", err: errors.New("broken"), want: "internal"},
		{name: "the kind the caller knows", kind: logger.DependencyRefused, err: errors.New("409"), want: "refused"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buffer := captureLogs(t)

			logger.DependencyFailure(context.Background(), logger.DependencyCall{
				Name: "keycloak", Operation: "create_user", Duration: 2 * time.Second, Kind: tt.kind, Err: tt.err,
			}, slog.String(logger.OnboardingIDKey, "o-1"))

			record := decode(t, buffer)
			assert.Equal(t, "WARN", record["level"])
			assert.Equal(t, "keycloak create_user "+tt.want, record["msg"])
			assert.Equal(t, "keycloak", record[logger.DependencyNameKey])
			assert.Equal(t, "create_user", record[logger.DependencyOperationKey])
			assert.InDelta(t, 2e9, record[logger.DurationKey], 0, "Nanoseconds")
			assert.Equal(t, tt.want, record[logger.ErrorKindKey])
			assert.Equal(t, tt.err.Error(), record[logger.ErrorCauseKey])
			assert.Equal(t, "o-1", record[logger.OnboardingIDKey])
			assert.NotContains(t, record, "error")
		})
	}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestDependencyFailure_AtTheLevelOfTheCall(t *testing.T) {
	buffer := captureLogs(t)

	logger.DependencyFailure(context.Background(), logger.DependencyCall{
		Name: "database", Operation: "find", Level: slog.LevelError, Err: io.EOF,
	})

	assert.Equal(t, "ERROR", decode(t, buffer)["level"])
}

func TestAmountBand(t *testing.T) {
	t.Parallel()

	tests := []struct {
		amount int64
		want   string
	}{
		{amount: 1, want: "under_100"},
		{amount: 99_99, want: "under_100"},
		{amount: 100_00, want: "100_to_1k"},
		{amount: 999_99, want: "100_to_1k"},
		{amount: 1_000_00, want: "1k_to_10k"},
		{amount: 9_999_99, want: "1k_to_10k"},
		{amount: 10_000_00, want: "10k_and_over"},
	}

	for _, tt := range tests {
		t.Run(strconv.FormatInt(tt.amount, 10), func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, logger.AmountBand(tt.amount))
		})
	}
}

// databaseError is an error of PostgreSQL, as the driver gives it.
type databaseError struct{ text, state string }

func (e *databaseError) Error() string    { return e.text }
func (e *databaseError) SQLState() string { return e.state }

func TestCause(t *testing.T) {
	t.Parallel()

	_, notANumber := strconv.ParseInt("marker", 10, 64)
	_, notATime := time.Parse(time.RFC3339, "marker")
	_, notWholeTime := time.Parse(time.RFC3339, "2026-12-22T15:02:11Z marker")
	payload := protojson.Unmarshal([]byte(`"marker"`), &wrapperspb.Int64Value{})

	var document struct {
		Version int64            `json:"version"`
		Labels  map[string]int64 `json:"labels"`
		At      time.Time        `json:"at"`
	}

	decodeInto := func(text string) error { return json.Unmarshal([]byte(text), &document) }

	var missing *databaseError

	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "nil", err: nil, want: ""},
		{name: "an ordinary error stays", err: errors.New(`relation "transfers" does not exist`), want: `relation "transfers" does not exist`},
		{
			name: "a failed call loses its path and query",
			err: fmt.Errorf("find user: %w", &url.Error{
				Op: "Get", URL: "http://keycloak:8080/users/marker?email=marker", Err: context.DeadlineExceeded,
			}),
			want: "find user: Get http://keycloak:8080: context deadline exceeded",
		},
		{name: "a text that is not a number", err: notANumber, want: "strconv.ParseInt: parsing [REDACTED]: invalid syntax"},
		{
			name: "a value the database could not read",
			err:  &databaseError{text: `invalid input syntax for type uuid: "marker"`, state: "22P02"},
			want: "invalid input syntax for type uuid: [REDACTED]",
		},
		{
			name: "a constraint keeps its name",
			err:  &databaseError{text: `violates unique constraint "users_key"`, state: "23505"},
			want: `violates unique constraint "users_key"`,
		},
		{name: "a payload that cannot be read", err: fmt.Errorf("decode: %w", payload), want: "decode: proto: payload not readable"},
		{
			name: "a value the database repeats with its own quotes",
			err:  &databaseError{text: `ERROR: invalid input syntax for type uuid: "mar"marker"ker\" (SQLSTATE 22P02)`, state: "22P02"},
			want: "ERROR: invalid input syntax for type uuid: [REDACTED] (SQLSTATE 22P02)",
		},
		{
			name: "a value of two lines the database repeats",
			err:  &databaseError{text: "invalid input syntax for type uuid: \"one\nmarker\"", state: "22P02"},
			want: "invalid input syntax for type uuid: [REDACTED]",
		},
		{name: "a text that is not a time", err: fmt.Errorf("read: %w", notATime), want: "read: parsing time [REDACTED]"},
		{name: "a time with more after it", err: notWholeTime, want: "parsing time [REDACTED]"},
		{name: "a time in a document", err: decodeInto(`{"at":"marker"}`), want: "parsing time [REDACTED]"},
		{
			name: "a number of a document that does not fit",
			err:  fmt.Errorf("decode: %w", decodeInto(`{"version":817263549.5}`)),
			want: "decode: json: cannot unmarshal number at .version into int64",
		},
		{name: "a key of a document", err: decodeInto(`{"labels":{"marker":"x"}}`), want: "json: cannot unmarshal string at .labels into int64"},
		{name: "a document of another type", err: decodeInto(`["marker"]`), want: "json: cannot unmarshal array into " + reflect.TypeOf(document).String()},
		{name: "an e-mail address with an apostrophe", err: errors.New("no user marker.o'brien@example.com"), want: "no user [REDACTED]"},
		{name: "an e-mail address in apostrophes", err: errors.New("no user 'marker@example.com'"), want: "no user '[REDACTED]'"},
		{name: "an e-mail address with a quoted name", err: errors.New(`no user "marker silva"@example.com`), want: "no user [REDACTED]"},
		{name: "an e-mail address", err: errors.New("550 <marker@example.com> unknown user"), want: "550 <[REDACTED]> unknown user"},
		{name: "a nil pointer", err: missing, want: "error without a text"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, logger.Cause(tt.err))
		})
	}
}
