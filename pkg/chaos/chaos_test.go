package chaos_test

import (
	"context"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/chaos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFaults_Inject(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		faults      chaos.Faults
		chance      float64
		wantErr     bool
		wantEnabled bool
	}{
		{name: "no fault", faults: chaos.Faults{}, chance: 0},
		{name: "a call below the rate fails", faults: chaos.Faults{ErrorRate: 0.3}, chance: 0.29, wantErr: true, wantEnabled: true},
		{name: "a call at the rate passes", faults: chaos.Faults{ErrorRate: 0.3}, chance: 0.3, wantEnabled: true},
		{name: "a rate of one fails every call", faults: chaos.Faults{ErrorRate: 1}, chance: 0.999, wantErr: true, wantEnabled: true},
		{name: "latency alone never fails", faults: chaos.Faults{Latency: time.Millisecond}, chance: 0, wantEnabled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			faults := tt.faults.WithChance(func() float64 { return tt.chance })

			err := faults.Inject(context.Background())

			assert.Equal(t, tt.wantEnabled, faults.Enabled())

			if tt.wantErr {
				require.ErrorIs(t, err, chaos.ErrInjected)
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestFaults_LatencyWaitsAndStopsWithTheContext(t *testing.T) {
	t.Parallel()

	faults := chaos.Faults{Latency: 30 * time.Millisecond}

	started := time.Now()
	require.NoError(t, faults.Inject(context.Background()))
	assert.GreaterOrEqual(t, time.Since(started), 30*time.Millisecond, "The call waits for the latency")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	assert.ErrorIs(t, chaos.Faults{Latency: time.Hour}.Inject(ctx), context.Canceled, "A cancelled call does not wait")
}

func TestParseRate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value   string
		want    float64
		wantErr bool
	}{
		{value: "", want: 0},
		{value: "0", want: 0},
		{value: " 0.25 ", want: 0.25},
		{value: "1", want: 1},
		{value: "1.5", wantErr: true},
		{value: "-0.1", wantErr: true},
		{value: "half", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.value, func(t *testing.T) {
			t.Parallel()

			rate, err := chaos.ParseRate("FRAUD_FAULT_ERROR_RATE", tt.value)

			if tt.wantErr {
				require.ErrorIs(t, err, chaos.ErrInvalidRate)
				assert.Contains(t, err.Error(), "FRAUD_FAULT_ERROR_RATE")

				return
			}

			require.NoError(t, err)
			assert.InDelta(t, tt.want, rate, 1e-9)
		})
	}
}
