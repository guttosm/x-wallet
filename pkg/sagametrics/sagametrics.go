// Package sagametrics counts the sagas of the wallet and measures how long they take.
//
// The service that owns the state of a saga reports it: the transfer-service for the transfer
// saga, the onboarding orchestrator for the onboarding saga. Report through aftercommit.Do, so a
// saga is counted once, when the change that starts or ends it is committed.
package sagametrics

import (
	"context"
	"sync"
	"time"

	"github.com/guttosm/x-wallet/pkg/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// The kinds of saga, the saga_type of every metric.
const (
	Transfer   = "transfer"
	Onboarding = "onboarding"
	// OnboardingTemporal is the same onboarding run on Temporal, so the dashboards compare the two
	OnboardingTemporal = "onboarding_temporal"
)

// Outcome is how a saga ended.
type Outcome string

// The ways a saga ends.
const (
	// Completed: every step succeeded.
	Completed Outcome = "completed"

	// Compensated: a step failed after others had succeeded, and they were undone.
	Compensated Outcome = "compensated"

	// Failed: the saga was refused before anything had to be undone, such as a transfer the
	// fraud check rejected or the source could not pay.
	Failed Outcome = "failed"
)

// The attributes of the metrics.
const (
	sagaTypeKey = attribute.Key("saga_type")
	outcomeKey  = attribute.Key("outcome")
	reasonKey   = attribute.Key("reason")
)

// durationBuckets are the bounds of the duration histogram, in seconds: a saga normally ends in
// under a second, and one stuck behind a restarted consumer can take a minute or more.
var durationBuckets = []float64{0.05, 0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 3, 5, 10, 30, 60, 120, 300}

// instruments are created on first use, from the meter provider telemetry.Setup installed.
var instruments = sync.OnceValue(func() *set {
	meter := otel.Meter(telemetry.InstrumentationName)

	// An instrument that cannot be created is replaced by a no-op, which the noop meter gives for
	// nil: metrics must never stop a saga
	started, _ := meter.Int64Counter("saga.started",
		metric.WithDescription("Sagas started, by saga_type"), metric.WithUnit("{saga}"))
	completed, _ := meter.Int64Counter("saga.completed",
		metric.WithDescription("Sagas that completed every step, by saga_type"), metric.WithUnit("{saga}"))
	compensated, _ := meter.Int64Counter("saga.compensated",
		metric.WithDescription("Sagas whose steps were undone after a later one failed, by saga_type and reason"), metric.WithUnit("{saga}"))
	failed, _ := meter.Int64Counter("saga.failed",
		metric.WithDescription("Sagas refused before anything had to be undone, by saga_type and reason"), metric.WithUnit("{saga}"))
	duration, _ := meter.Float64Histogram("saga.duration",
		metric.WithDescription("Time from the start of a saga to its end, by saga_type and outcome"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(durationBuckets...))

	return &set{started: started, completed: completed, compensated: compensated, failed: failed, duration: duration}
})

// set holds the instruments.
type set struct {
	started, completed, compensated, failed metric.Int64Counter
	duration                                metric.Float64Histogram
}

// Started counts a saga that started.
func Started(ctx context.Context, sagaType string) {
	if counter := instruments().started; counter != nil {
		counter.Add(ctx, 1, metric.WithAttributes(sagaTypeKey.String(sagaType)))
	}
}

// Ended counts a saga that ended and records how long it took.
//
//   - The reason is a tag of the compensated and failed counters only. The reasons are a closed set
//     the services define, so the tag stays small.
//   - reason: why it did not complete, such as "insufficient funds". Empty when it completed.
func Ended(ctx context.Context, sagaType string, outcome Outcome, reason string, took time.Duration) {
	set := instruments()

	tags := []attribute.KeyValue{sagaTypeKey.String(sagaType)}

	var counter metric.Int64Counter

	switch outcome {
	case Completed:
		counter = set.completed
	case Compensated:
		counter = set.compensated
		tags = append(tags, reasonKey.String(reason))
	case Failed:
		counter = set.failed
		tags = append(tags, reasonKey.String(reason))
	}

	if counter != nil {
		counter.Add(ctx, 1, metric.WithAttributes(tags...))
	}

	if set.duration != nil {
		set.duration.Record(ctx, took.Seconds(),
			metric.WithAttributes(sagaTypeKey.String(sagaType), outcomeKey.String(string(outcome))))
	}
}
