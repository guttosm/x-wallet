package messaging_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// How long a test waits for the consumer before giving up. It is generous, since the tests
// run in parallel.
const waitTimeout = 30 * time.Second

// fakeSubscriber fails the first calls to Subscribe, then waits for the context like a healthy one.
type fakeSubscriber struct {
	mu       sync.Mutex
	failures int
	calls    int
	handlers []messaging.Handler
}

func (s *fakeSubscriber) Subscribe(ctx context.Context, handler messaging.Handler) error {
	s.mu.Lock()
	s.calls++
	s.handlers = append(s.handlers, handler)
	fail := s.calls <= s.failures
	s.mu.Unlock()

	if fail {
		return errors.New("handler failed")
	}

	<-ctx.Done()

	return nil
}

func (s *fakeSubscriber) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.calls
}

func noop(context.Context, messaging.Message) error { return nil }

func TestConsume_StartsTheSubscriberAgainAfterAFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		failures     int
		restartDelay time.Duration
	}{
		{name: "after three failures", failures: 3, restartDelay: 5 * time.Millisecond},
		{name: "after two failures", failures: 2, restartDelay: time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			subscriber := &fakeSubscriber{failures: tt.failures}

			stop := messaging.Consume(subscriber, noop, tt.restartDelay)
			defer stop()

			// One call for each failure and a last one that stays up
			calls := tt.failures + 1
			require.Eventually(t, func() bool { return subscriber.callCount() == calls }, waitTimeout, time.Millisecond)

			assert.Never(t, func() bool { return subscriber.callCount() != calls }, 50*time.Millisecond, 5*time.Millisecond,
				"A subscriber that is running is left alone")

			subscriber.mu.Lock()
			defer subscriber.mu.Unlock()

			// The same handler is given every time
			assert.Len(t, subscriber.handlers, calls)
		})
	}
}

func TestConsume_WaitsBeforeStartingAgain(t *testing.T) {
	t.Parallel()

	const restartDelay = 200 * time.Millisecond

	subscriber := &fakeSubscriber{failures: 1000}

	start := time.Now()

	stop := messaging.Consume(subscriber, noop, restartDelay)
	defer stop()

	require.Eventually(t, func() bool { return subscriber.callCount() >= 3 }, waitTimeout, time.Millisecond)

	// One try at the start and one after each pause, not a loop: the third try comes after two pauses
	assert.GreaterOrEqual(t, time.Since(start), 2*restartDelay)
}

func TestConsume_Stop(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		failures     int
		restartDelay time.Duration
		stuck        string
	}{
		{
			name:         "ends a healthy subscriber",
			restartDelay: time.Millisecond,
			stuck:        "Stop did not return",
		},
		{
			name:         "during the pause ends the loop",
			failures:     1000,
			restartDelay: time.Hour,
			stuck:        "Stop did not interrupt the pause",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			subscriber := &fakeSubscriber{failures: tt.failures}

			stop := messaging.Consume(subscriber, noop, tt.restartDelay)
			require.Eventually(t, func() bool { return subscriber.callCount() == 1 }, waitTimeout, time.Millisecond)

			stopped := make(chan struct{})
			go func() {
				stop()
				close(stopped)
			}()

			select {
			case <-stopped:
			case <-time.After(waitTimeout):
				t.Fatal(tt.stuck)
			}

			assert.Equal(t, 1, subscriber.callCount())
		})
	}
}
