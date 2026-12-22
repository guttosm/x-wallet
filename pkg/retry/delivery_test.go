package retry_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The lines of a message: one for each attempt that is tried again, and one for its end, all with the
// same ids. Nothing else is logged about it.
//
//nolint:paralleltest // captures the default logger of the process
func TestHandler_Lines(t *testing.T) {
	tests := []struct {
		name string
		errs []error
		// The outcome and the attempt of each line.
		outcomes []any
		attempts []float64
	}{
		{name: "handled at once", outcomes: []any{"handled"}, attempts: []float64{1}},
		{name: "handled after a retry", errs: []error{errTemporary}, outcomes: []any{nil, "handled"}, attempts: []float64{1, 2}},
		{name: "permanent", errs: []error{retry.Permanent(errUnknown)}, outcomes: []any{"dead_lettered"}, attempts: []float64{1}},
		{
			name: "retries exhausted", errs: []error{errTemporary, errTemporary, errTemporary, errTemporary},
			outcomes: []any{nil, nil, nil, "dead_lettered"}, attempts: []float64{1, 2, 3, 4},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buffer bytes.Buffer

			previous := slog.Default()
			t.Cleanup(func() { slog.SetDefault(previous) })
			slog.SetDefault(logger.New(&buffer, "test-service"))

			calls := 0
			next := failing(&calls, tt.errs...)

			// What the inbox does before the effects of the event
			identify := func(ctx context.Context, message messaging.Message) error {
				messaging.DeliveryFrom(ctx).Identify("e-1", "TransferRequested", "saga-1", "req-1")
				return next(ctx, message)
			}

			// What the subscriber does around the handler
			delivery := messaging.NewDelivery("wallet.transfer.events", 1, 7, "fraud-service", "e-1", "TransferRequested")
			ctx := messaging.WithDelivery(context.Background(), delivery)
			err := newHandler(t, identify, &deadLetters{}, fastPolicy())(ctx, newMessage())
			delivery.Log(ctx, time.Millisecond, err)

			require.NoError(t, err)

			decoder := json.NewDecoder(&buffer)
			for i, outcome := range tt.outcomes {
				var record map[string]any
				require.NoError(t, decoder.Decode(&record))

				assert.Equal(t, outcome, record["outcome"])
				assert.InDelta(t, tt.attempts[i], record["attempt"], 0)
				assert.InDelta(t, 7, record["messaging.offset"], 0)
				assert.Equal(t, "fraud-service", record["messaging.consumer_group"])
				assert.Equal(t, "e-1", record["event_id"])
				assert.Equal(t, "saga-1", record["saga_id"])
				assert.Equal(t, "req-1", record["correlation_id"])

				if outcome == nil {
					assert.Equal(t, "consume wallet.transfer.events retrying", record["msg"])
					assert.Equal(t, "WARN", record["level"])
					assert.Contains(t, record, "retry_in")
				}
			}

			assert.False(t, decoder.More(), "No other line about the message")
		})
	}
}
