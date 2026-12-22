package service_test

import (
	"context"
	"testing"

	"github.com/guttosm/x-wallet/pkg/chaos"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/service"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingService counts the transfers that reached the real check.
type countingService struct {
	service.FraudService

	calls int
}

func (c *countingService) Evaluate(context.Context, pgx.Tx, *events.Envelope) error {
	c.calls++
	return nil
}

func TestWithFaults(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		faults    chaos.Faults
		chance    float64
		wantErr   bool
		wantCalls int
	}{
		{name: "no faults leaves the check as it is", faults: chaos.Faults{}, wantCalls: 1},
		{name: "a call that fails decides nothing", faults: chaos.Faults{ErrorRate: 0.5}, chance: 0.1, wantErr: true, wantCalls: 0},
		{name: "a call that passes is checked", faults: chaos.Faults{ErrorRate: 0.5}, chance: 0.9, wantCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			inner := &countingService{}
			check := service.WithFaults(inner, tt.faults.WithChance(func() float64 { return tt.chance }))

			err := check.Evaluate(context.Background(), nil, &events.Envelope{})

			assert.Equal(t, tt.wantCalls, inner.calls)

			if !tt.wantErr {
				require.NoError(t, err)
				return
			}

			require.ErrorIs(t, err, chaos.ErrInjected)
			assert.False(t, retry.IsPermanent(err), "An injected fault is temporary, so the event is retried")
		})
	}
}

func TestWithFaults_WithoutFaultsIsTheSameService(t *testing.T) {
	t.Parallel()

	inner := &countingService{}

	assert.Same(t, service.FraudService(inner), service.WithFaults(inner, chaos.Faults{}))
}
