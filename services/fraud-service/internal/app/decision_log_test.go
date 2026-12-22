package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// captureLogs replaces the default logger by one that writes to a buffer for the duration of the test.
// The default logger belongs to the process, so a test that captures it cannot run in parallel.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	var buffer bytes.Buffer
	slog.SetDefault(logger.New(&buffer, "test-service", logger.WithLevel(slog.LevelDebug)))

	return &buffer
}

// decisionsIn returns the fields of each decision line, without the ones every line has.
func decisionsIn(t *testing.T, logs string) []map[string]any {
	t.Helper()

	var found []map[string]any

	for line := range strings.Lines(logs) {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))

		if _, decision := record[logger.EventNameKey]; !decision {
			continue
		}

		for _, field := range []string{"time", "level", "service", "env", "version", "correlation_id"} {
			delete(record, field)
		}

		found = append(found, record)
	}

	return found
}

// consume handles a message as the subscriber does, with the line it writes when the message ends.
func consume(t *testing.T, handle messaging.Handler, message messaging.Message) {
	t.Helper()

	delivery := messaging.NewDelivery(message.Topic, 0, 1, "test-group", "", "")
	ctx := messaging.WithDelivery(context.Background(), delivery)

	err := handle(ctx, message)
	delivery.Log(ctx, time.Millisecond, err)
	require.NoError(t, err)
}

// What must never be in a log. The amount is long enough not to be found by chance in an id or a time.
const (
	markerSource = "acc-marker-source"
	markerAmount = "918273645546"
)

// assertNoMarkers checks that the logs of a full handling carry no account id and no amount.
func assertNoMarkers(t *testing.T, logs string) {
	t.Helper()

	require.NotEmpty(t, logs)

	// Not "acc-" alone: a group of a UUID can end with it
	for _, marker := range []string{"marker", markerAmount, markerAmount[:len(markerAmount)-2]} {
		assert.NotContains(t, logs, marker)
	}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestSagaHandler_LogsEachDecisionOnce(t *testing.T) {
	tests := []struct {
		name string
		// The transfers of one account, in cents. The line of the last one is checked.
		amounts     []string
		wantOutcome string
		wantReason  string
		wantBand    string
	}{
		{name: "approved", amounts: []string{"10000"}, wantOutcome: "success", wantBand: "100_to_1k"},
		{name: "over the limit of a transfer", amounts: []string{"10001"}, wantOutcome: "failure", wantReason: "transfer_limit", wantBand: "100_to_1k"},
		{name: "over the limit of the day", amounts: []string{"9000", "9000", "9000"}, wantOutcome: "failure", wantReason: "daily_limit", wantBand: "under_100"},
		{name: "too many", amounts: []string{"100", "100", "100", "100"}, wantOutcome: "failure", wantReason: "velocity", wantBand: "under_100"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newSagaEnv(t)
			handle := env.handler(t, env.service, &deadLetters{})
			logs := captureLogs(t)

			var (
				transferID string
				last       messaging.Message
			)

			for _, amount := range tt.amounts {
				logs.Reset()

				transferID, _, last = requested("acc-001", amount)
				consume(t, handle, last)
			}

			message := "fraud.decision " + tt.wantOutcome
			want := map[string]any{
				"evt.name": "fraud.decision", "evt.outcome": tt.wantOutcome,
				"transfer_id": transferID, "saga_id": transferID, "currency": "BRL", "amount_band": tt.wantBand,
			}

			if tt.wantReason != "" {
				want["evt.reason"] = tt.wantReason
				message += " (" + tt.wantReason + ")"
			}

			want["msg"] = message

			assert.Equal(t, []map[string]any{want}, decisionsIn(t, logs.String()))

			// The same message again, and the same request under other event ids
			logs.Reset()
			deliverInOrder(t, handle, append(repeated(2, last), reissued(t, 2, last)...))
			assert.Empty(t, decisionsIn(t, logs.String()), "A duplicate decides nothing")
		})
	}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestSagaHandler_LogsNoDecisionThatWasRolledBack(t *testing.T) {
	tests := []struct {
		name     string
		failures int
		want     int
	}{
		{name: "an attempt that is rolled back logs nothing, the one that commits logs once", failures: 2, want: 1},
		{name: "a check that never commits logs nothing", failures: 100, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newSagaEnv(t)
			flaky := &flakyService{FraudService: env.service, failures: tt.failures, afterDeciding: true}
			logs := captureLogs(t)

			_, _, message := requested("acc-001", "1500")
			consume(t, env.handler(t, flaky, &deadLetters{}), message)

			assert.Len(t, decisionsIn(t, logs.String()), tt.want)
		})
	}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestSagaHandler_LogsNoAccountAndNoAmount(t *testing.T) {
	env := newSagaEnv(t)
	dlq := &deadLetters{}
	handle := env.handler(t, env.service, dlq)
	logs := captureLogs(t)

	_, _, small := requested(markerSource, "1500")
	_, _, large := requested(markerSource, markerAmount)
	// Dead-lettered: an amount that is not valid, and one that cannot be read
	_, _, negative := requested(markerSource, "-"+markerAmount)
	_, _, unreadable := requested(markerSource, markerSource)

	for _, message := range []messaging.Message{small, large, large, negative, unreadable} {
		consume(t, handle, message)
	}

	deliverInOrder(t, handle, reissued(t, 1, large))

	assert.Len(t, dlq.sent(), 2)
	assert.Len(t, decisionsIn(t, logs.String()), 2)
	assertNoMarkers(t, logs.String())
}
