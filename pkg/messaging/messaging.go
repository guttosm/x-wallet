// Package messaging defines how services publish and consume messages,
// independently of the broker behind it.
package messaging

import (
	"context"
	"fmt"
	"slices"
)

// Message is a record exchanged through the broker.
type Message struct {
	// The topic the message is published to or was consumed from.
	Topic string
	// The partitioning key. Messages with the same key keep their order.
	Key string
	// The body of the message.
	Value []byte
	// Metadata that travels with the message.
	Headers map[string]string
}

// Handler processes one consumed message.
//
// Returning nil marks the message as processed. Returning an error means it was not
// processed, so the subscriber must not confirm it to the broker.
type Handler func(ctx context.Context, message Message) error

// PublishError reports the messages of a batch that the broker did not confirm.
// The other messages of that batch were published.
type PublishError struct {
	// Why each message failed, by its position in the batch.
	Failed map[int]error
}

// Error describes how many messages failed and the first failure.
func (e *PublishError) Error() string {
	if len(e.Failed) == 0 {
		return "no message failed"
	}

	first := slices.Min(e.positions())

	return fmt.Sprintf("%d message(s) not published, the first one at position %d: %v",
		len(e.Failed), first, e.Failed[first])
}

// Unwrap exposes the failures, in batch order, to errors.Is and errors.As.
func (e *PublishError) Unwrap() []error {
	positions := e.positions()
	slices.Sort(positions)

	causes := make([]error, 0, len(positions))
	for _, position := range positions {
		causes = append(causes, e.Failed[position])
	}

	return causes
}

// positions lists where in the batch the failed messages were.
func (e *PublishError) positions() []int {
	positions := make([]int, 0, len(e.Failed))
	for position := range e.Failed {
		positions = append(positions, position)
	}

	return positions
}

// Publisher sends messages to the broker.
type Publisher interface {
	// Publish sends the messages and returns once the broker has answered for all of them.
	// When only some were confirmed, the error is a *PublishError naming the ones that failed.
	Publish(ctx context.Context, messages ...Message) error
}

// Subscriber consumes messages from the broker on behalf of a consumer group.
type Subscriber interface {
	// Subscribe delivers messages to the handler until the context is cancelled or the
	// handler fails. A message is confirmed to the broker only after the handler returns nil.
	// Messages with the same key arrive in order. Others may be delivered at the same time, so
	// the handler must be safe for concurrent use.
	Subscribe(ctx context.Context, handler Handler) error
}
