package messaging

import (
	"context"
	"log/slog"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
)

// Outcomes of a message, in the line that ends it.
const (
	// OutcomeHandled is for a consumed message whose effects are committed.
	OutcomeHandled = "handled"
	// OutcomeDuplicate is for a consumed message that was handled before, so nothing happened.
	OutcomeDuplicate = "duplicate"
	// OutcomeDeadLettered is for a consumed message that was given up on.
	OutcomeDeadLettered = "dead_lettered"
	// OutcomeFailed is for a message that was not consumed, and comes again, or not published.
	OutcomeFailed = "failed"
	// OutcomePublished is for a message the broker confirmed.
	OutcomePublished = "published"
)

// deadLetterReasonKey is the field that says why a message was given up on.
const deadLetterReasonKey = "dead_letter_reason"

// Delivery is what is known about one consumed message while it is handled, for its log lines.
//
//   - The subscriber creates it, puts it in the context of the handler with WithDelivery and writes
//     one line with Log when the message ends. The layers in between only note what they know: the
//     retry the attempts and the dead letter, the inbox the event and the duplicate.
//   - It belongs to the goroutine that handles the message, and is not safe for concurrent use.
//   - The methods that note something do nothing on a nil Delivery, which is what DeliveryFrom gives
//     to a handler that no subscriber called, such as in a test.
type Delivery struct {
	topic     string
	partition int32
	offset    int64
	group     string

	eventID       string
	eventType     string
	sagaID        string
	correlationID string

	attempt          int
	outcome          string
	deadLetterReason string
	cause            error
}

// NewDelivery starts the record of a message.
//
//   - eventID, eventType: from the headers of the message. Empty when it has none.
func NewDelivery(topic string, partition int32, offset int64, group, eventID, eventType string) *Delivery {
	return &Delivery{
		topic: topic, partition: partition, offset: offset, group: group,
		eventID: eventID, eventType: eventType,
		attempt: 1, outcome: OutcomeHandled,
	}
}

// deliveryKey is the context key of the Delivery.
type deliveryKey struct{}

// WithDelivery returns a context that carries the record of the message being handled.
func WithDelivery(ctx context.Context, delivery *Delivery) context.Context {
	return context.WithValue(ctx, deliveryKey{}, delivery)
}

// DeliveryFrom returns the record of the message being handled, or nil outside of a subscriber.
func DeliveryFrom(ctx context.Context) *Delivery {
	delivery, _ := ctx.Value(deliveryKey{}).(*Delivery)
	return delivery
}

// Identify notes the event the message carries, once its body was read.
func (d *Delivery) Identify(eventID, eventType, sagaID, correlationID string) {
	if d == nil {
		return
	}

	d.eventID, d.eventType, d.sagaID, d.correlationID = eventID, eventType, sagaID, correlationID
}

// Attempt notes that the handler runs for the nth time, from 1. What an earlier attempt noted about
// the end of the message no longer counts.
func (d *Delivery) Attempt(n int) {
	if d == nil {
		return
	}

	d.attempt, d.outcome = n, OutcomeHandled
}

// Duplicate notes that the event was handled before.
func (d *Delivery) Duplicate() {
	if d == nil {
		return
	}

	d.outcome = OutcomeDuplicate
}

// DeadLettered notes that the message was given up on, and is in the dead-letter topic.
//
//   - reason: one of the DeadLetterReason values.
//   - cause: the error of the last attempt.
func (d *Delivery) DeadLettered(reason string, cause error) {
	if d == nil {
		return
	}

	d.outcome, d.deadLetterReason, d.cause = OutcomeDeadLettered, reason, cause
}

// LogRetry writes the line of an attempt that failed and is tried again.
func (d *Delivery) LogRetry(ctx context.Context, maxAttempts int, delay time.Duration, cause error) {
	if d == nil {
		return
	}

	ctx = d.context(ctx)

	slog.LogAttrs(ctx, slog.LevelWarn, "consume "+d.topic+" retrying", d.attrs(3,
		slog.Int("max_attempts", maxAttempts),
		slog.Duration("retry_in", delay),
		slog.String(logger.ErrorCauseKey, logger.Cause(cause)),
	)...)
}

// Log writes the line that ends the message, as "consume wallet.fraud.events handled".
//
//   - duration: how long it took, with its retries and the waits between them.
//   - err: what the handler returned. An error means that the message was not committed.
//   - Uses the error level for a message that failed or was given up on, and info for the rest.
func (d *Delivery) Log(ctx context.Context, duration time.Duration, err error) {
	outcome, cause := d.outcome, d.cause
	if err != nil {
		outcome, cause = OutcomeFailed, err
	}

	level := slog.LevelInfo

	switch {
	case err != nil && ctx.Err() != nil:
		// A shutdown is not a failure of the message: it is delivered again
		level = slog.LevelWarn
	case cause != nil:
		level = slog.LevelError
	}

	ctx = d.context(ctx)

	if !slog.Default().Enabled(ctx, level) {
		return
	}

	attrs := d.attrs(4, slog.String(logger.OutcomeKey, outcome), slog.Duration(logger.DurationKey, duration))

	if outcome == OutcomeDeadLettered {
		attrs = append(attrs, slog.String(deadLetterReasonKey, d.deadLetterReason))
	}

	if cause != nil {
		attrs = append(attrs, slog.String(logger.ErrorCauseKey, logger.Cause(cause)))
	}

	slog.LogAttrs(ctx, level, "consume "+d.topic+" "+outcome, attrs...)
}

// attrs returns the fields every line of the message has, followed by the ones given.
//
//   - room: how many fields the caller adds in all, so the list is allocated once.
func (d *Delivery) attrs(room int, more ...slog.Attr) []slog.Attr {
	attrs := make([]slog.Attr, 0, 7+room)
	attrs = append(attrs,
		slog.String(logger.MessagingTopicKey, d.topic),
		slog.Int(logger.MessagingPartitionKey, int(d.partition)),
		slog.Int64(logger.MessagingOffsetKey, d.offset),
		slog.String(logger.MessagingConsumerGroupKey, d.group),
	)

	if d.eventID != "" {
		attrs = append(attrs, slog.String(logger.EventIDKey, d.eventID))
	}

	if d.eventType != "" {
		attrs = append(attrs, slog.String(logger.EventTypeKey, d.eventType))
	}

	attrs = append(attrs, slog.Int(logger.AttemptKey, d.attempt))

	return append(attrs, more...)
}

// context returns ctx with the ids of the event, which the handler of the message had in its own
// context and the layers around it do not.
func (d *Delivery) context(ctx context.Context) context.Context {
	if d.sagaID != "" {
		ctx = logger.WithSagaID(ctx, d.sagaID)
	}

	if d.correlationID != "" {
		ctx = logger.WithCorrelationID(ctx, d.correlationID)
	}

	return ctx
}
