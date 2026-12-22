package retry_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	errTemporary = errors.New("database unavailable")
	errUnknown   = errors.New("unknown account")
)

// fastPolicy retries quickly, so the tests do not wait.
func fastPolicy() retry.Policy {
	return retry.Policy{
		MaxAttempts:    4,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
		Multiplier:     2,
	}
}

// deadLetters records what is sent to the dead-letter topic.
type deadLetters struct {
	mu       sync.Mutex
	messages []messaging.Message
	err      error
}

func (d *deadLetters) Publish(_ context.Context, messages ...messaging.Message) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.err != nil {
		return d.err
	}
	d.messages = append(d.messages, messages...)

	return nil
}

func (d *deadLetters) sent() []messaging.Message {
	d.mu.Lock()
	defer d.mu.Unlock()

	return append([]messaging.Message(nil), d.messages...)
}

// failing returns a handler that fails with the errors given, one per call, then succeeds.
func failing(calls *int, errs ...error) messaging.Handler {
	return func(context.Context, messaging.Message) error {
		defer func() { *calls++ }()

		if *calls < len(errs) {
			return errs[*calls]
		}

		return nil
	}
}

func newMessage() messaging.Message {
	return messaging.Message{
		Topic:   "wallet.transfer.events",
		Key:     "transfer-1",
		Value:   []byte(`{"event_id":"0194f3a2-7c1e-7d4b-9a57-000000000001"}`),
		Headers: map[string]string{"event_id": "0194f3a2-7c1e-7d4b-9a57-000000000001", "event_type": "TransferRequested"},
	}
}

func newHandler(t *testing.T, next messaging.Handler, dlq messaging.Publisher, policy retry.Policy) messaging.Handler {
	t.Helper()

	handler, err := retry.Handler(next, dlq, policy)
	require.NoError(t, err)

	return handler
}

func TestHandler_Retries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// errs are what the handler returns, one per call, before it succeeds
		errs          []error
		expectedCalls int
		// The dead letter expected. The message must not be dead-lettered when the reason is empty.
		expectedReason   string
		expectedAttempts string
	}{
		{name: "success is not retried", expectedCalls: 1},
		{
			name:          "temporary error is retried until it succeeds",
			errs:          []error{errTemporary, errTemporary},
			expectedCalls: 3,
		},
		{
			// The handler runs MaxAttempts times
			name:             "temporary error that keeps happening is dead-lettered",
			errs:             []error{errTemporary, errTemporary, errTemporary, errTemporary, errTemporary},
			expectedCalls:    4,
			expectedReason:   messaging.DeadLetterReasonRetriesExhausted,
			expectedAttempts: "4",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dlq := &deadLetters{}
			calls := 0

			handler := newHandler(t, failing(&calls, tt.errs...), dlq, fastPolicy())

			// The consumer moves on even when the handler gave up: the message is in the dead-letter topic
			require.NoError(t, handler(context.Background(), newMessage()))
			assert.Equal(t, tt.expectedCalls, calls)

			sent := dlq.sent()

			if tt.expectedReason == "" {
				assert.Empty(t, sent)
				return
			}

			require.Len(t, sent, 1)
			assert.Equal(t, tt.expectedReason, sent[0].Headers[messaging.HeaderDeadLetterReason])
			assert.Equal(t, tt.expectedAttempts, sent[0].Headers[messaging.HeaderDeadLetterAttempts])
		})
	}
}

func TestHandler_PermanentErrorIsDeadLetteredWithoutRetries(t *testing.T) {
	t.Parallel()

	dlq := &deadLetters{}
	calls := 0
	message := newMessage()

	// The policy would allow more attempts, but a permanent error does not use them
	handler := newHandler(t, failing(&calls, retry.Permanent(errUnknown)), dlq, fastPolicy())

	require.NoError(t, handler(context.Background(), message))
	assert.Equal(t, 1, calls)

	sent := dlq.sent()
	require.Len(t, sent, 1)

	// Where the message goes, and what it carries
	assert.Equal(t, "wallet.transfer.events.dlq", sent[0].Topic)
	assert.Equal(t, message.Key, sent[0].Key)
	assert.Equal(t, message.Value, sent[0].Value)

	// The original headers are kept, with the ones that explain the failure
	assert.Equal(t, message.Headers["event_id"], sent[0].Headers["event_id"])
	assert.Equal(t, message.Headers["event_type"], sent[0].Headers["event_type"])
	assert.Equal(t, "wallet.transfer.events", sent[0].Headers[messaging.HeaderDeadLetterTopic])
	assert.Equal(t, "unknown account", sent[0].Headers[messaging.HeaderDeadLetterError])
	assert.Equal(t, messaging.DeadLetterReasonPermanent, sent[0].Headers[messaging.HeaderDeadLetterReason])
	assert.Equal(t, "1", sent[0].Headers[messaging.HeaderDeadLetterAttempts])

	failedAt, err := time.Parse(time.RFC3339, sent[0].Headers[messaging.HeaderDeadLetterFailedAt])
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now(), failedAt, time.Minute)

	// The message that was consumed is not changed
	assert.NotContains(t, message.Headers, messaging.HeaderDeadLetterReason)
}

func TestHandler_ErrorsThatCannotBeFixedAreRecognised(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
	}{
		{name: "message is not a valid event", err: fmt.Errorf("failed to parse message: %w", events.ErrInvalidEnvelope)},
		{name: "payload is not the declared one", err: fmt.Errorf("decode: %w", events.ErrPayloadMismatch)},
		{name: "marked by the handler, then wrapped", err: fmt.Errorf("debit: %w", retry.Permanent(errUnknown))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dlq := &deadLetters{}
			calls := 0

			handler := newHandler(t, failing(&calls, tt.err), dlq, fastPolicy())

			require.NoError(t, handler(context.Background(), newMessage()))
			assert.Equal(t, 1, calls)
			require.Len(t, dlq.sent(), 1)
			assert.Equal(t, messaging.DeadLetterReasonPermanent, dlq.sent()[0].Headers[messaging.HeaderDeadLetterReason])
		})
	}
}

func TestHandler_FailureToDeadLetterIsAnError(t *testing.T) {
	t.Parallel()

	errBrokerDown := errors.New("broker down")
	dlq := &deadLetters{err: errBrokerDown}
	calls := 0

	handler := newHandler(t, failing(&calls, retry.Permanent(errUnknown)), dlq, fastPolicy())

	// The message must not be committed: it is neither handled nor in the dead-letter topic
	err := handler(context.Background(), newMessage())

	require.Error(t, err)
	assert.ErrorIs(t, err, errBrokerDown)
	assert.ErrorIs(t, err, errUnknown, "The error of the handler is not lost")
}

func TestHandler_CancelledContextLeavesTheMessageForRedelivery(t *testing.T) {
	t.Parallel()

	dlq := &deadLetters{}
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0

	policy := fastPolicy()
	policy.InitialBackoff = time.Minute
	policy.MaxBackoff = time.Minute

	next := func(context.Context, messaging.Message) error {
		calls++
		return errTemporary
	}
	handler := newHandler(t, next, dlq, policy)

	// The consumer is shut down while the message waits for its next attempt
	time.AfterFunc(50*time.Millisecond, cancel)

	start := time.Now()
	err := handler(ctx, newMessage())

	assert.ErrorIs(t, err, errTemporary)
	assert.Less(t, time.Since(start), 10*time.Second, "The wait must end with the context")
	assert.Equal(t, 1, calls)
	assert.Empty(t, dlq.sent(), "A shutdown must not send messages to the dead-letter topic")
}

func TestHandler_CancelledContextDoesNotDeadLetterAPermanentError(t *testing.T) {
	t.Parallel()

	dlq := &deadLetters{}
	ctx, cancel := context.WithCancel(context.Background())

	next := func(context.Context, messaging.Message) error {
		cancel()
		return retry.Permanent(errUnknown)
	}

	err := newHandler(t, next, dlq, fastPolicy())(ctx, newMessage())

	assert.ErrorIs(t, err, errUnknown)
	assert.Empty(t, dlq.sent())
}

func TestHandler_LongErrorIsTruncated(t *testing.T) {
	t.Parallel()

	dlq := &deadLetters{}
	calls := 0

	long := errors.New(strings.Repeat("é", 2000))
	handler := newHandler(t, failing(&calls, retry.Permanent(long)), dlq, fastPolicy())

	require.NoError(t, handler(context.Background(), newMessage()))

	text := dlq.sent()[0].Headers[messaging.HeaderDeadLetterError]
	assert.LessOrEqual(t, len(text), 1024)
	assert.NotEmpty(t, text)
	assert.Equal(t, strings.Repeat("é", len([]rune(text))), text, "A character must not be cut in half")
}

func TestHandler_InvalidPolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*retry.Policy)
	}{
		{name: "no attempts", mutate: func(p *retry.Policy) { p.MaxAttempts = 0 }},
		{name: "no initial backoff", mutate: func(p *retry.Policy) { p.InitialBackoff = 0 }},
		{name: "max backoff below initial", mutate: func(p *retry.Policy) { p.MaxBackoff = p.InitialBackoff - 1 }},
		{name: "shrinking backoff", mutate: func(p *retry.Policy) { p.Multiplier = 0.5 }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// A valid policy, with one thing wrong
			policy := fastPolicy()
			tt.mutate(&policy)

			handler, err := retry.Handler(failing(new(int)), &deadLetters{}, policy)

			assert.ErrorIs(t, err, retry.ErrInvalidPolicy)
			assert.Nil(t, handler)
		})
	}
}

func TestHandler_DefaultPolicyIsValid(t *testing.T) {
	t.Parallel()

	_, err := retry.Handler(failing(new(int)), &deadLetters{}, retry.DefaultPolicy())

	assert.NoError(t, err, "The default policy is valid")
}

func TestPolicy_DelayGrowsExponentiallyWithJitterUpToTheMaximum(t *testing.T) {
	t.Parallel()

	policy := retry.Policy{
		MaxAttempts:    10,
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     time.Second,
		Multiplier:     2,
	}

	tests := []struct {
		name    string
		attempt int
		// wait is the wait of the attempt before jitter. Jitter allows from half to all of it.
		wait time.Duration
	}{
		{name: "first attempt waits the initial backoff", attempt: 1, wait: 100 * time.Millisecond},
		{name: "second attempt waits twice as long", attempt: 2, wait: 200 * time.Millisecond},
		{name: "third attempt doubles the wait again", attempt: 3, wait: 400 * time.Millisecond},
		{name: "fourth attempt is still below the maximum", attempt: 4, wait: 800 * time.Millisecond},
		{name: "fifth attempt stops at the maximum", attempt: 5, wait: time.Second},
		{name: "sixth attempt stays at the maximum", attempt: 6, wait: time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			seen := map[time.Duration]bool{}

			for range 200 {
				delay := policy.Delay(tt.attempt)

				assert.GreaterOrEqual(t, delay, tt.wait/2, "attempt %d", tt.attempt)
				assert.LessOrEqual(t, delay, tt.wait, "attempt %d", tt.attempt)

				seen[delay] = true
			}

			assert.Greater(t, len(seen), 1, "attempt %d: the delay must vary", tt.attempt)
		})
	}
}

func TestPermanent(t *testing.T) {
	t.Parallel()

	assert.NoError(t, retry.Permanent(nil))

	err := retry.Permanent(errUnknown)

	assert.True(t, retry.IsPermanent(err))
	assert.ErrorIs(t, err, errUnknown)
	assert.Equal(t, errUnknown.Error(), err.Error(), "The text of the error is not changed")
	assert.False(t, retry.IsPermanent(errTemporary))
	assert.False(t, retry.IsPermanent(nil))
}
