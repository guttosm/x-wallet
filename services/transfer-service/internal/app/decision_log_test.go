package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/jackc/pgx/v5"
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
	markerSource      = "acc-marker-source"
	markerDestination = "acc-marker-destination"
	markerAmount      = "918273645546"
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

// decision is the line of a decision about the transfer of the fixtures: 1500 cents in BRL.
func decision(name, outcome, reason, step string) map[string]any {
	message := name + " " + outcome
	line := map[string]any{
		"evt.name": name, "evt.outcome": outcome, "transfer_id": fixtureTransferID, "saga_id": fixtureTransferID,
		"currency": "BRL", "amount_band": "under_100",
	}

	if reason != "" {
		line["evt.reason"] = reason
		message += " (" + reason + ")"
	}

	if step != "" {
		line["step"] = step
	}

	line["msg"] = message

	return line
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestSagaHandler_LogsEachDecisionOnce(t *testing.T) {
	approved := decision("saga.step", "success", "", "fraud_approved")
	debited := decision("saga.step", "success", "", "debited")

	tests := []struct {
		name   string
		events []string
		want   []map[string]any
	}{
		{
			name:   "completed",
			events: []string{"FraudApproved", "AccountDebited", "AccountCredited"},
			want:   []map[string]any{approved, debited, decision("transfer.completed", "success", "", "")},
		},
		{
			name:   "rejected by fraud",
			events: []string{"FraudRejected"},
			want:   []map[string]any{decision("transfer.rejected", "failure", "daily_limit", "")},
		},
		{
			name:   "insufficient funds",
			events: []string{"FraudApproved", "InsufficientFunds"},
			want:   []map[string]any{approved, decision("transfer.rejected", "failure", "insufficient_funds", "")},
		},
		{
			name:   "reversed because the destination is blocked",
			events: []string{"FraudApproved", "AccountDebited", "CreditFailed", "DebitReversed"},
			want: []map[string]any{
				approved, debited,
				decision("saga.step", "failure", "account_blocked", "compensating"),
				decision("transfer.reversed", "failure", "account_blocked", ""),
			},
		},
		{
			name:   "an event that outran the one before it logs both steps, and the late one nothing",
			events: []string{"AccountDebited", "FraudApproved"},
			want:   []map[string]any{approved, debited},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newSagaEnv(t)
			handle := env.handler(env.service)
			saga := fixtureMessages(t, tt.events)
			logs := captureLogs(t)

			deliverInOrder(t, handle, saga)
			assert.Equal(t, tt.want, decisionsIn(t, logs.String()))

			// The same messages again, and the same news under other event ids
			logs.Reset()
			deliverInOrder(t, handle, saga)
			deliverInOrder(t, handle, reissued(t, saga...))
			assert.Empty(t, decisionsIn(t, logs.String()), "A duplicate decides nothing")
		})
	}
}

// rollingBack does the work of ApplyEvent and then fails, a number of times, like a commit that does
// not go through.
type rollingBack struct {
	service.TransferService

	failures int
}

func (r *rollingBack) ApplyEvent(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	if err := r.TransferService.ApplyEvent(ctx, tx, envelope); err != nil {
		return err
	}

	if r.failures > 0 {
		r.failures--
		return errors.New("connection reset by peer")
	}

	return nil
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestSagaHandler_LogsNoDecisionThatWasRolledBack(t *testing.T) {
	tests := []struct {
		name     string
		failures int
		want     int
	}{
		{name: "an attempt that is rolled back logs nothing, the one that commits logs once", failures: 2, want: 1},
		{name: "an event that never commits logs nothing", failures: 100, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newSagaEnv(t)
			logs := captureLogs(t)

			consume(t, env.handler(&rollingBack{TransferService: env.service, failures: tt.failures}), fixtureMessage(t, "FraudRejected"))

			assert.Len(t, decisionsIn(t, logs.String()), tt.want)
		})
	}
}

// sagaMessage is an event about a transfer, with the payload given.
func sagaMessage(aggregate, transferID, eventType, payload string) messaging.Message {
	value := `{"event_id":"` + uuid.NewString() + `","type":"` + eventType + `","version":1,"aggregate_id":"` + transferID +
		`","correlation_id":"req-1","saga_id":"` + transferID + `","occurred_at":"2026-12-03T14:07:31Z","payload":` + payload + `}`

	return messaging.Message{Topic: events.Topic(aggregate), Key: transferID, Value: []byte(value)}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestSagaHandler_LogsNoAccountAndNoAmount(t *testing.T) {
	env := newSagaEnv(t)

	transfer, err := entity.NewTransfer(markerSource, markerDestination, 918273645546, "BRL", time.Now())
	require.NoError(t, err)

	ctx := context.Background()
	tx, err := env.pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, env.repo.Create(ctx, tx, transfer))
	require.NoError(t, tx.Commit(ctx))

	id := `"transfer_id":"` + transfer.ID + `"`
	moved := `{` + id + `,"account_id":"` + markerSource + `","amount":"` + markerAmount + `","currency":"BRL"}`

	logs := captureLogs(t)
	handle := env.handler(env.service)

	for _, message := range []messaging.Message{
		sagaMessage(events.AggregateFraud, transfer.ID, "FraudApproved", `{`+id+`}`),
		// Not readable: dead-lettered with an error that quotes the value
		sagaMessage(events.AggregateLedger, transfer.ID, "AccountDebited", `{`+id+`,"amount":"`+markerSource+`"}`),
		sagaMessage(events.AggregateLedger, transfer.ID, "AccountDebited", moved),
		// A text this service does not know, from another service
		sagaMessage(events.AggregateLedger, transfer.ID, "CreditFailed", `{`+id+`,"reason":"`+markerDestination+` holds `+markerAmount+`"}`),
		// Contradicts the transfer: dead-lettered
		sagaMessage(events.AggregateLedger, transfer.ID, "AccountCredited", moved),
		sagaMessage(events.AggregateLedger, transfer.ID, "DebitReversed", moved),
	} {
		consume(t, handle, message)
	}

	assert.Len(t, env.dlq.sent(), 2)
	assertNoMarkers(t, logs.String())

	lines := decisionsIn(t, logs.String())
	require.Len(t, lines, 4)
	assert.Equal(t, "transfer.reversed failure (credit_failed)", lines[3]["msg"], "An unknown text gives the general code")
	assert.Equal(t, "10k_and_over", lines[3][logger.AmountBandKey])
}
