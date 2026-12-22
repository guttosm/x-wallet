package messaging_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// logOf returns the only line that write logs through the default logger, which belongs to the
// process: a test that uses it cannot run in parallel.
func logOf(t *testing.T, write func()) map[string]any {
	t.Helper()

	previous := slog.Default()
	defer slog.SetDefault(previous)

	var buffer bytes.Buffer
	slog.SetDefault(logger.New(&buffer, "test-service"))

	write()

	var record map[string]any
	require.NoError(t, json.Unmarshal(buffer.Bytes(), &record), "Expected one line, got: %s", buffer.String())

	return record
}

//nolint:paralleltest // captures the default logger of the process, see logOf
func TestDelivery_Log(t *testing.T) {
	errBroken := errors.New("broken")

	tests := []struct {
		name        string
		note        func(d *messaging.Delivery)
		err         error
		cancelled   bool
		wantLevel   string
		wantOutcome string
		wantAttempt float64
		wantReason  any
		wantCause   any
	}{
		{name: "handled", note: func(*messaging.Delivery) {}, wantLevel: "INFO", wantOutcome: "handled", wantAttempt: 1},
		{name: "duplicate", note: (*messaging.Delivery).Duplicate, wantLevel: "INFO", wantOutcome: "duplicate", wantAttempt: 1},
		{name: "handled at the third attempt", note: func(d *messaging.Delivery) { d.Attempt(3) }, wantLevel: "INFO", wantOutcome: "handled", wantAttempt: 3},
		{
			name: "dead-lettered", wantLevel: "ERROR", wantOutcome: "dead_lettered", wantAttempt: 5,
			note: func(d *messaging.Delivery) {
				d.Attempt(5)
				d.DeadLettered(messaging.DeadLetterReasonRetriesExhausted, errBroken)
			},
			wantReason: "retries_exhausted", wantCause: "broken",
		},
		{name: "failed", note: func(*messaging.Delivery) {}, err: errBroken, wantLevel: "ERROR", wantOutcome: "failed", wantAttempt: 1, wantCause: "broken"},
		{
			name: "stopped by a shutdown", note: func(*messaging.Delivery) {}, err: errBroken, cancelled: true,
			wantLevel: "WARN", wantOutcome: "failed", wantAttempt: 1, wantCause: "broken",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if tt.cancelled {
				cancel()
			}

			record := logOf(t, func() {
				delivery := messaging.NewDelivery("wallet.fraud.events", 2, 41, "ledger-service", "e-0", "Old")
				delivery.Identify("e-1", "FraudApproved", "saga-1", "req-1")
				tt.note(delivery)
				delivery.Log(ctx, 3*time.Millisecond, tt.err)
			})

			assert.Equal(t, tt.wantLevel, record["level"])
			assert.Equal(t, "consume wallet.fraud.events "+tt.wantOutcome, record["msg"])
			assert.Equal(t, "wallet.fraud.events", record["messaging.topic"])
			assert.InDelta(t, 2, record["messaging.partition"], 0)
			assert.InDelta(t, 41, record["messaging.offset"], 0)
			assert.Equal(t, "ledger-service", record["messaging.consumer_group"])
			assert.Equal(t, "e-1", record["event_id"])
			assert.Equal(t, "FraudApproved", record["event_type"])
			assert.Equal(t, "saga-1", record["saga_id"])
			assert.Equal(t, "req-1", record["correlation_id"])
			assert.InDelta(t, tt.wantAttempt, record["attempt"], 0)
			assert.Equal(t, tt.wantOutcome, record["outcome"])
			assert.InDelta(t, 3e6, record["duration"], 0)
			assert.Equal(t, tt.wantReason, record["dead_letter_reason"])
			assert.Equal(t, tt.wantCause, record["error.cause"])
		})
	}
}

// A handler that no subscriber called has no record, and the layers note what they know anyway.
func TestDelivery_Nil(t *testing.T) {
	t.Parallel()

	delivery := messaging.DeliveryFrom(context.Background())
	require.Nil(t, delivery)

	assert.NotPanics(t, func() {
		delivery.Identify("e-1", "FraudApproved", "saga-1", "req-1")
		delivery.Attempt(2)
		delivery.Duplicate()
		delivery.DeadLettered(messaging.DeadLetterReasonPermanent, errors.New("broken"))
		delivery.LogRetry(context.Background(), 5, time.Second, errors.New("broken"))
	})
}
