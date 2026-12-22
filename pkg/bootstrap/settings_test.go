package bootstrap_test

import (
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequireSettings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		settings map[string]bool
		wantErr  string
	}{
		{name: "no setting is required", settings: nil},
		{
			name:     "every setting has a value",
			settings: map[string]bool{"SERVER_PORT": true, "DATABASE_URL": true, "KAFKA_BROKERS": true},
		},
		{
			name:     "one setting is missing",
			settings: map[string]bool{"SERVER_PORT": true, "DATABASE_URL": false, "KAFKA_BROKERS": true},
			wantErr:  "missing required settings: DATABASE_URL",
		},
		{
			// All of them are named at once, always in the same order
			name:     "every setting is missing",
			settings: map[string]bool{"SERVER_PORT": false, "DATABASE_URL": false, "KAFKA_BROKERS": false},
			wantErr:  "missing required settings: DATABASE_URL, KAFKA_BROKERS, SERVER_PORT",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := bootstrap.RequireSettings(tt.settings)

			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}

			require.ErrorIs(t, err, bootstrap.ErrMissingSettings)
			assert.EqualError(t, err, tt.wantErr)
		})
	}
}

func TestSplitList(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value string
		want  []string
	}{
		{name: "empty", value: "", want: nil},
		{name: "only separators and spaces", value: " , ,", want: nil},
		{name: "one item", value: "kafka:9092", want: []string{"kafka:9092"}},
		{name: "several items", value: "kafka-1:9092,kafka-2:9092", want: []string{"kafka-1:9092", "kafka-2:9092"}},
		{name: "spaces around the items", value: " kafka-1:9092 , kafka-2:9092 ", want: []string{"kafka-1:9092", "kafka-2:9092"}},
		{name: "empty items are dropped", value: "kafka-1:9092,,kafka-2:9092,", want: []string{"kafka-1:9092", "kafka-2:9092"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, bootstrap.SplitList(tt.value))
		})
	}
}

func TestParseDuration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		value   string
		want    time.Duration
		wantErr bool
	}{
		{name: "blank takes the fallback", value: "  ", want: time.Minute},
		{name: "seconds", value: "90s", want: 90 * time.Second},
		{name: "minutes", value: " 2m ", want: 2 * time.Minute},
		{name: "zero turns a feature off", value: "0", want: 0},
		{name: "a number without unit", value: "30", wantErr: true},
		{name: "a negative duration", value: "-1m", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := bootstrap.ParseDuration("TRANSFER_SLA", tt.value, time.Minute)

			if tt.wantErr {
				require.ErrorIs(t, err, bootstrap.ErrInvalidDuration)
				assert.Contains(t, err.Error(), "TRANSFER_SLA")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseBool(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		value   string
		want    bool
		wantErr bool
	}{
		{name: "blank is off", value: "  "},
		{name: "false", value: "false"},
		{name: "true", value: " true ", want: true},
		{name: "one", value: "1", want: true},
		{name: "not a boolean", value: "yes please", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := bootstrap.ParseBool("KAFKA_TLS", tt.value)

			if tt.wantErr {
				require.ErrorIs(t, err, bootstrap.ErrInvalidBool)
				assert.Contains(t, err.Error(), "KAFKA_TLS")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
