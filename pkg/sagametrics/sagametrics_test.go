package sagametrics_test

import (
	"context"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/sagametrics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// reader collects what the package reports. The instruments are created on first use, from the
// global provider, so it is installed before any test runs.
var reader = sdkmetric.NewManualReader()

func TestMain(m *testing.M) {
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))

	m.Run()
}

// collect returns the counters by name and tags, and the number of durations recorded by outcome.
func collect(t *testing.T) (counters map[string]map[attribute.Distinct]int64, durations map[string]uint64) {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))

	counters = map[string]map[attribute.Distinct]int64{}
	durations = map[string]uint64{}

	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch points := m.Data.(type) {
			case metricdata.Sum[int64]:
				counters[m.Name] = map[attribute.Distinct]int64{}
				for _, point := range points.DataPoints {
					counters[m.Name][point.Attributes.Equivalent()] = point.Value
				}
			case metricdata.Histogram[float64]:
				for _, point := range points.DataPoints {
					outcome, _ := point.Attributes.Value("outcome")
					durations[outcome.AsString()] += point.Count
				}
			}
		}
	}

	return counters, durations
}

//nolint:paralleltest // the counters are cumulative and shared by the process: the steps must not interleave with another test
func TestStartedAndEnded(t *testing.T) {
	ctx := context.Background()

	sagametrics.Started(ctx, sagametrics.Transfer)
	sagametrics.Started(ctx, sagametrics.Transfer)
	sagametrics.Started(ctx, sagametrics.Onboarding)

	sagametrics.Ended(ctx, sagametrics.Transfer, sagametrics.Completed, "", 700*time.Millisecond)
	sagametrics.Ended(ctx, sagametrics.Transfer, sagametrics.Compensated, "destination account is blocked", 2*time.Second)
	sagametrics.Ended(ctx, sagametrics.Transfer, sagametrics.Failed, "insufficient funds", 300*time.Millisecond)
	sagametrics.Ended(ctx, sagametrics.Transfer, sagametrics.Failed, "insufficient funds", 400*time.Millisecond)

	counters, durations := collect(t)

	tags := func(kv ...attribute.KeyValue) attribute.Distinct {
		set := attribute.NewSet(kv...)
		return set.Equivalent()
	}
	transfer := attribute.String("saga_type", "transfer")

	tests := []struct {
		metric string
		tags   attribute.Distinct
		want   int64
	}{
		{"saga.started", tags(transfer), 2},
		{"saga.started", tags(attribute.String("saga_type", "onboarding")), 1},
		{"saga.completed", tags(transfer), 1},
		{"saga.compensated", tags(transfer, attribute.String("reason", "destination account is blocked")), 1},
		{"saga.failed", tags(transfer, attribute.String("reason", "insufficient funds")), 2},
	}

	for _, tt := range tests {
		assert.Equal(t, tt.want, counters[tt.metric][tt.tags], "%s %v", tt.metric, tt.tags)
	}

	assert.Equal(t, map[string]uint64{"completed": 1, "compensated": 1, "failed": 2}, durations,
		"Every ended saga has its duration recorded, by outcome")
}
