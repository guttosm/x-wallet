package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

var errBrokerDown = errors.New("broker down")

// collectLag reads the relay metrics the way an exporter would.
func collectLag(t *testing.T, reader sdkmetric.Reader) (pending int64, lag float64) {
	t.Helper()

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &collected))

	found := 0
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "outbox.pending":
				gauge, ok := m.Data.(metricdata.Gauge[int64])
				require.True(t, ok)
				require.Len(t, gauge.DataPoints, 1)
				pending = gauge.DataPoints[0].Value
				found++
			case "outbox.lag":
				gauge, ok := m.Data.(metricdata.Gauge[float64])
				require.True(t, ok)
				require.Len(t, gauge.DataPoints, 1)
				lag = gauge.DataPoints[0].Value
				found++
			}
		}
	}
	require.Equal(t, 2, found, "Expected the metrics outbox.pending and outbox.lag")

	return pending, lag
}

func TestRelay_PublishPending_PublishesAndMarksEvents(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx := context.Background()
	publisher := &fakePublisher{}
	relay := outbox.NewRelay(pool, publisher)

	eventID := addEvent(t, pool, "transfer", "transfer-1")

	published, err := relay.PublishPending(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, published)

	messages := publisher.published()
	require.Len(t, messages, 1)
	assert.Equal(t, "wallet.transfer.events", messages[0].Topic)
	assert.Equal(t, "transfer-1", messages[0].Key)
	assert.Equal(t, map[string]string{
		events.HeaderEventID:       eventID,
		events.HeaderEventType:     "TransferRequested",
		events.HeaderCorrelationID: "req-123",
	}, messages[0].Headers)

	envelope, err := events.Parse(messages[0].Value)
	require.NoError(t, err)
	assert.Equal(t, eventID, envelope.EventID)
	assert.Equal(t, "transfer-1", envelope.AggregateID)

	assert.Equal(t, 1, countEvents(t, pool, "published_at IS NOT NULL"))

	// A published event is not published again
	published, err = relay.PublishPending(ctx)
	require.NoError(t, err)
	assert.Zero(t, published)
	assert.Len(t, publisher.published(), 1)
}

func TestRelay_PublishPending_NothingPending(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	publisher := &fakePublisher{}

	published, err := outbox.NewRelay(pool, publisher).PublishPending(context.Background())

	require.NoError(t, err)
	assert.Zero(t, published)
	assert.Empty(t, publisher.published())
}

func TestRelay_PublishPending_KeepsOrderWithinAggregate(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx := context.Background()
	publisher := &fakePublisher{}
	relay := outbox.NewRelay(pool, publisher)

	a1 := addEvent(t, pool, "transfer", "transfer-a")
	a2 := addEvent(t, pool, "transfer", "transfer-a")
	b1 := addEvent(t, pool, "transfer", "transfer-b")
	a3 := addEvent(t, pool, "transfer", "transfer-a")
	b2 := addEvent(t, pool, "transfer", "transfer-b")

	// Each batch carries only the oldest pending event of every aggregate
	for _, expected := range []int{2, 2, 1, 0} {
		published, err := relay.PublishPending(ctx)
		require.NoError(t, err)
		assert.Equal(t, expected, published)
	}

	assert.Equal(t, []string{a1, b1, a2, b2, a3}, publisher.publishedIDs())
}

func TestRelay_PublishPending_SameAggregateIDInDifferentTypes(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	publisher := &fakePublisher{}

	addEvent(t, pool, "transfer", "42")
	addEvent(t, pool, "account", "42")

	published, err := outbox.NewRelay(pool, publisher).PublishPending(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 2, published)

	messages := publisher.published()
	require.Len(t, messages, 2)
	assert.Equal(t, "wallet.transfer.events", messages[0].Topic)
	assert.Equal(t, "wallet.account.events", messages[1].Topic)
}

func TestRelay_PublishPending_FailureKeepsEventsPending(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx := context.Background()
	publisher := &fakePublisher{}
	relay := outbox.NewRelay(pool, publisher)

	first := addEvent(t, pool, "transfer", "transfer-1")
	second := addEvent(t, pool, "transfer", "transfer-2")

	publisher.failWith(errBrokerDown)

	published, err := relay.PublishPending(ctx)
	assert.ErrorIs(t, err, errBrokerDown)
	assert.Zero(t, published)
	assert.Equal(t, 2, countEvents(t, pool, "published_at IS NULL"))

	// The locks were released, so the same events go out once the broker is back
	publisher.failWith(nil)

	published, err = relay.PublishPending(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, published)
	assert.Equal(t, []string{first, second}, publisher.publishedIDs())
	assert.Zero(t, countEvents(t, pool, "published_at IS NULL"))
}

func TestRelay_PublishPending_MarksOnlyTheEventsTheBrokerConfirmed(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx := context.Background()
	publisher := &fakePublisher{}
	relay := outbox.NewRelay(pool, publisher)

	a1 := addEvent(t, pool, "transfer", "transfer-a")
	a2 := addEvent(t, pool, "transfer", "transfer-a")
	b1 := addEvent(t, pool, "transfer", "transfer-b")
	b2 := addEvent(t, pool, "transfer", "transfer-b")

	// The broker refuses the events of transfer-a and accepts the others
	publisher.reject("transfer-a", errBrokerDown)

	for _, expected := range []int{1, 1, 0} {
		published, err := relay.PublishPending(ctx)
		assert.ErrorIs(t, err, errBrokerDown)
		assert.Equal(t, expected, published)
	}

	// The accepted events went out once, however many times the rest of their batch failed
	assert.Equal(t, []string{b1, b2}, publisher.publishedIDs())
	assert.Equal(t, 2, countEvents(t, pool, "published_at IS NULL"))

	publisher.acceptAll()

	for range 2 {
		published, err := relay.PublishPending(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, published)
	}
	assert.Equal(t, []string{b1, b2, a1, a2}, publisher.publishedIDs())
	assert.Zero(t, countEvents(t, pool, "published_at IS NULL"))
}

func TestRelay_PublishPending_MarksPublishedBatchWhenStopped(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// The relay is stopped right after the broker accepted the batch
	publisher := &fakePublisher{afterPublish: cancel}

	addEvent(t, pool, "transfer", "transfer-1")

	published, err := outbox.NewRelay(pool, publisher).PublishPending(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, published)

	// Otherwise the event would be published again by the next relay
	assert.Zero(t, countEvents(t, pool, "published_at IS NULL"))
}

func TestRelay_PublishPending_SkipsAggregateHeldByAnotherReplica(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx := context.Background()
	publisher := &fakePublisher{}
	relay := outbox.NewRelay(pool, publisher)

	a1 := addEvent(t, pool, "transfer", "transfer-a")
	a2 := addEvent(t, pool, "transfer", "transfer-a")
	b1 := addEvent(t, pool, "transfer", "transfer-b")

	// Another replica is in the middle of publishing the first event of transfer-a
	other, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = other.Rollback(ctx) }()

	_, err = other.Exec(ctx, "SELECT id FROM outbox WHERE id = $1 FOR UPDATE", a1)
	require.NoError(t, err)

	// The relay neither waits for it nor publishes its successor ahead of it
	published, err := relay.PublishPending(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, published)
	assert.Equal(t, []string{b1}, publisher.publishedIDs())

	published, err = relay.PublishPending(ctx)
	require.NoError(t, err)
	assert.Zero(t, published)

	// The other replica gave up, so transfer-a is published in order
	require.NoError(t, other.Rollback(ctx))

	for range 2 {
		published, err = relay.PublishPending(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, published)
	}
	assert.Equal(t, []string{b1, a1, a2}, publisher.publishedIDs())
}

func TestRelay_PublishPending_ConcurrentReplicas(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx := context.Background()

	const (
		aggregates         = 30
		eventsPerAggregate = 10
		replicas           = 4
	)

	// What each aggregate must see, in order
	expected := make(map[string][]string, aggregates)
	for range eventsPerAggregate {
		for a := range aggregates {
			aggregateID := fmt.Sprintf("transfer-%d", a)
			expected[aggregateID] = append(expected[aggregateID], addEvent(t, pool, "transfer", aggregateID))
		}
	}

	// A slow broker keeps the batches of the replicas overlapping
	publisher := &fakePublisher{delay: 5 * time.Millisecond}

	errs := make([]error, replicas)

	var wg sync.WaitGroup
	for i := range replicas {
		wg.Add(1)
		go func() {
			defer wg.Done()

			relay := outbox.NewRelay(pool, publisher)
			for idle := 0; idle < 3; {
				published, err := relay.PublishPending(ctx)
				if err != nil {
					errs[i] = err
					return
				}

				// A replica that finds nothing may just have lost the race for the heads
				if published == 0 {
					idle++
					time.Sleep(10 * time.Millisecond)
					continue
				}
				idle = 0
			}
		}()
	}
	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}

	messages := publisher.published()
	assert.Len(t, messages, aggregates*eventsPerAggregate, "Every event is published exactly once")

	actual := make(map[string][]string, aggregates)
	for _, message := range messages {
		actual[message.Key] = append(actual[message.Key], message.Headers[events.HeaderEventID])
	}
	assert.Equal(t, expected, actual, "Events of an aggregate are published in the order they were stored")

	assert.Zero(t, countEvents(t, pool, "published_at IS NULL"))
}

func TestRelay_Start_PublishesEventsAsTheyAreStored(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	publisher := &fakePublisher{}

	stop := outbox.NewRelay(pool, publisher).Start()

	first := addEvent(t, pool, "transfer", "transfer-1")
	second := addEvent(t, pool, "transfer", "transfer-1")
	third := addEvent(t, pool, "transfer", "transfer-1")

	require.Eventually(t, func() bool { return len(publisher.published()) == 3 },
		10*time.Second, 20*time.Millisecond)
	assert.Equal(t, []string{first, second, third}, publisher.publishedIDs())

	stop()

	// A stopped relay leaves new events in the outbox
	addEvent(t, pool, "transfer", "transfer-1")
	time.Sleep(time.Second)

	assert.Len(t, publisher.published(), 3)
	assert.Equal(t, 1, countEvents(t, pool, "published_at IS NULL"))
}

//nolint:paralleltest // replaces the meter provider of the process, which the relays of the tests share
func TestRelay_Start_ReportsLagAndRecoversFromBrokerFailure(t *testing.T) {
	pool := newPool(t)

	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	publisher := &fakePublisher{}
	publisher.failWith(errBrokerDown)

	stop := outbox.NewRelay(pool, publisher).Start()
	defer stop()

	// The gauges are registered when the relay starts
	require.Eventually(t, func() bool {
		var collected metricdata.ResourceMetrics
		return reader.Collect(context.Background(), &collected) == nil && len(collected.ScopeMetrics) > 0
	}, 10*time.Second, 20*time.Millisecond)

	pending, lag := collectLag(t, reader)
	assert.Zero(t, pending)
	assert.Zero(t, lag)

	// While the broker is down the events pile up and the lag grows
	for range 3 {
		addEvent(t, pool, "transfer", "transfer-1")
	}
	time.Sleep(500 * time.Millisecond)

	pending, lag = collectLag(t, reader)
	assert.Equal(t, int64(3), pending)
	assert.GreaterOrEqual(t, lag, 0.5)
	assert.Empty(t, publisher.published())

	// Once it is back the relay catches up on its own
	publisher.failWith(nil)

	require.Eventually(t, func() bool { return len(publisher.published()) == 3 },
		10*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool {
		pending, lag = collectLag(t, reader)
		return pending == 0 && lag == 0
	}, 10*time.Second, 20*time.Millisecond)
}

func TestDeletePublished(t *testing.T) {
	t.Parallel()

	pool := newPool(t)
	ctx := context.Background()

	old := addEvent(t, pool, "transfer", "transfer-1")
	recent := addEvent(t, pool, "transfer", "transfer-2")
	pending := addEvent(t, pool, "transfer", "transfer-3")

	_, err := pool.Exec(ctx, "UPDATE outbox SET created_at = $1::timestamptz, published_at = CASE WHEN id = $2 THEN NULL ELSE $1::timestamptz END WHERE id IN ($2, $3)",
		time.Now().Add(-2*outbox.Retention), pending, old)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, "UPDATE outbox SET published_at = now() WHERE id = $1", recent)
	require.NoError(t, err)

	deleted, err := outbox.DeletePublished(ctx, pool)

	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)
	assert.Equal(t, 1, countEvents(t, pool, "published_at IS NULL"), "An event that was not published is kept however old it is")
	assert.Equal(t, 1, countEvents(t, pool, "published_at IS NOT NULL"))
}
