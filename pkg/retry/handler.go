package retry

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/guttosm/x-wallet/pkg/messaging"
)

// maxErrorLength caps the error text copied to the dead-letter message, in bytes.
const maxErrorLength = 1024

// Handler wraps a message handler with the retry policy and a dead-letter topic.
//
//   - A temporary error is retried after a backoff with jitter, until MaxAttempts is reached.
//   - A permanent error is not retried.
//   - A message that gave up is published to <topic>.dlq with its original key, body and headers,
//     plus the dlq_* headers that say why. After that the handler returns nil, so the consumer
//     commits the offset and moves on to the next message.
//   - If the dead-letter publish fails the handler returns an error, and the message is not
//     committed. A message is never dropped without being in the dead-letter topic.
//   - If the context is cancelled, the handler returns the last error and nothing is dead-lettered:
//     the message stays uncommitted and is delivered again.
//   - Each attempt, and the dead letter, are noted in the messaging.Delivery of the message, whose
//     line the subscriber writes. A failure that is tried again has a line of its own.
//   - next: the handler to protect. Wrap the inbox handler, so every attempt is its own transaction
//     and a failed one leaves nothing behind.
//
// The error is ErrInvalidPolicy if the policy cannot be used.
func Handler(next messaging.Handler, deadLetters messaging.Publisher, policy Policy) (messaging.Handler, error) {
	if err := policy.validate(); err != nil {
		return nil, err
	}

	return func(ctx context.Context, message messaging.Message) error {
		delivery := messaging.DeliveryFrom(ctx)

		for attempt := 1; ; attempt++ {
			delivery.Attempt(attempt)

			err := next(ctx, message)
			if err == nil {
				return nil
			}

			// A shutdown is not a failure of the message
			if ctx.Err() != nil {
				return err
			}

			reason := ""

			switch {
			case IsPermanent(err):
				reason = messaging.DeadLetterReasonPermanent
			case attempt >= policy.MaxAttempts:
				reason = messaging.DeadLetterReasonRetriesExhausted
			}

			if reason != "" {
				return deadLetter(ctx, deadLetters, message, err, reason, attempt)
			}

			delay := policy.Delay(attempt)
			delivery.LogRetry(ctx, policy.MaxAttempts, delay, err)

			if !wait(ctx, delay) {
				return err
			}
		}
	}, nil
}

// wait sleeps for the delay. It returns false if the context was cancelled first.
func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// deadLetter publishes the message to the dead-letter topic of the topic it came from.
func deadLetter(
	ctx context.Context,
	deadLetters messaging.Publisher,
	message messaging.Message,
	cause error,
	reason string,
	attempts int,
) error {
	headers := make(map[string]string, len(message.Headers)+5)
	for name, value := range message.Headers {
		headers[name] = value
	}

	headers[messaging.HeaderDeadLetterTopic] = message.Topic
	headers[messaging.HeaderDeadLetterError] = truncate(cause.Error(), maxErrorLength)
	headers[messaging.HeaderDeadLetterReason] = reason
	headers[messaging.HeaderDeadLetterAttempts] = strconv.Itoa(attempts)
	headers[messaging.HeaderDeadLetterFailedAt] = time.Now().UTC().Format(time.RFC3339)

	dead := messaging.Message{
		Topic:   messaging.DeadLetterTopic(message.Topic),
		Key:     message.Key,
		Value:   message.Value,
		Headers: headers,
	}

	if err := deadLetters.Publish(ctx, dead); err != nil {
		return fmt.Errorf("failed to dead-letter message from %s: %w", message.Topic,
			errors.Join(err, cause))
	}

	messaging.DeliveryFrom(ctx).DeadLettered(reason, cause)

	return nil
}

// truncate cuts the text to at most n bytes without splitting a character.
func truncate(text string, n int) string {
	if len(text) <= n {
		return text
	}

	return strings.ToValidUTF8(text[:n], "")
}
