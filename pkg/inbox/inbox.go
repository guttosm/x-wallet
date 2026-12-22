// Package inbox makes message consumers idempotent. A consumer records each event it handles
// in the same transaction as the effects of the event, so an event delivered twice has its
// effects applied once.
package inbox

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/aftercommit"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrInvalidMessage is returned when a message cannot be handled because it, or the call, is incomplete.
var ErrInvalidMessage = errors.New("invalid message")

// The primary key makes the insert wait for a concurrent transaction that is handling the
// same event. If that one commits the insert does nothing, if it rolls back the insert wins.
const insertProcessed = `
INSERT INTO processed_messages (consumer, event_id)
VALUES ($1, $2)
ON CONFLICT DO NOTHING`

// Func applies the effects of an event.
//
//   - tx: the transaction the effects must be written with. It commits only if Func returns nil.
type Func func(ctx context.Context, tx pgx.Tx) error

// EventFunc applies the effects of a parsed event, like Func.
type EventFunc func(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error

// Process runs fn once for an event, however many times the event is delivered.
//
//   - Records the event and runs fn in one transaction. Both commit, or neither does.
//   - If the event was already recorded, fn does not run and the line of the message says duplicate.
//   - If fn fails the record is rolled back with its effects, so the event can be tried again.
//   - Replicas handling the same event at the same time are safe: one waits for the other.
//   - consumer: name of the consumer. Each consumer deduplicates on its own, so two consumers of
//     the same event both handle it. Use the name of the consumer group.
//
// It returns true if fn ran, false if the event was a duplicate. The error is ErrInvalidMessage for
// bad arguments, or the error of fn or of the database.
func Process(ctx context.Context, pool *pgxpool.Pool, consumer, eventID string, fn Func) (bool, error) {
	if consumer == "" {
		return false, fmt.Errorf("%w: consumer is required", ErrInvalidMessage)
	}

	if uuid.Validate(eventID) != nil {
		return false, fmt.Errorf("%w: event id must be a UUID", ErrInvalidMessage)
	}

	if fn == nil {
		return false, fmt.Errorf("%w: handler function is required", ErrInvalidMessage)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to begin inbox transaction: %w", err)
	}
	// Discards the record and the effects when anything fails. It does nothing after a commit
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	result, err := tx.Exec(ctx, insertProcessed, consumer, eventID)
	if err != nil {
		return false, fmt.Errorf("failed to record message: %w", err)
	}

	if result.RowsAffected() == 0 {
		messaging.DeliveryFrom(ctx).Duplicate()
		return false, nil
	}

	// What fn reports through aftercommit only happens once its effects are committed
	hookCtx, runHooks := aftercommit.With(ctx)

	if err := fn(hookCtx, tx); err != nil {
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("failed to commit inbox transaction: %w", err)
	}

	runHooks(ctx)

	return true, nil
}

// Handler adapts an event function to a messaging.Handler that ignores duplicates.
//
//   - Parses the message body as an event envelope.
//   - Puts the correlation_id and saga_id of the event in the context, so the logs of fn carry
//     them, and in the line of the message.
//   - A body that is not a valid envelope is an error. It cannot succeed on a retry, which is for
//     the retry policy to decide. Until then it stops the consumer, never skipped
//     silently.
func Handler(pool *pgxpool.Pool, consumer string, fn EventFunc) messaging.Handler {
	return func(ctx context.Context, message messaging.Message) error {
		envelope, err := events.Parse(message.Value)
		if err != nil {
			return fmt.Errorf("failed to parse message from %s: %w", message.Topic, err)
		}

		messaging.DeliveryFrom(ctx).Identify(envelope.EventID, envelope.Type, envelope.SagaID, envelope.CorrelationID)

		ctx = logger.WithCorrelationID(ctx, envelope.CorrelationID)
		if envelope.SagaID != "" {
			ctx = logger.WithSagaID(ctx, envelope.SagaID)
		}

		_, err = Process(ctx, pool, consumer, envelope.EventID, func(ctx context.Context, tx pgx.Tx) error {
			return fn(ctx, tx, envelope)
		})

		return err
	}
}
