// Package outbox implements the transactional outbox: an event is stored in the database
// together with the state change that produced it, and published to the broker afterwards.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/telemetry"
	"github.com/jackc/pgx/v5"
)

// ErrInvalidEvent is returned when an event cannot be stored in the outbox.
var ErrInvalidEvent = errors.New("invalid outbox event")

// created_at is the moment of the insert, not of the start of the transaction, so that
// two transactions changing the same aggregate leave their events in commit order.
const insertEvent = `
INSERT INTO outbox (id, aggregate_type, aggregate_id, event_type, payload, headers, created_at)
VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp())`

// Add stores an event in the outbox, to be published after the transaction commits.
//
//   - Stores the whole envelope as the message body, and its identifiers as message headers.
//   - Nothing is sent to the broker here. The relay publishes the event once it is committed, so an
//     event exists if and only if the state change it describes exists.
//   - tx: the transaction that changes the aggregate. The event commits or rolls back with it.
//   - aggregateType: the kind of aggregate the event is about, e.g. "transfer". It defines the
//     topic.
//
// The error is ErrInvalidEvent if the event is incomplete, or the database error.
func Add(ctx context.Context, tx pgx.Tx, aggregateType string, envelope *events.Envelope) error {
	if aggregateType == "" {
		return fmt.Errorf("%w: aggregate type is required", ErrInvalidEvent)
	}

	if envelope == nil {
		return fmt.Errorf("%w: envelope is required", ErrInvalidEvent)
	}

	if err := envelope.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidEvent, err)
	}

	payload, err := json.Marshal(envelope)
	if err != nil {
		return fmt.Errorf("failed to encode outbox event: %w", err)
	}

	headers := map[string]string{
		events.HeaderEventID:       envelope.EventID,
		events.HeaderEventType:     envelope.Type,
		events.HeaderCorrelationID: envelope.CorrelationID,
	}

	// The span that produced the event is stored with it, so the relay and every consumer after
	// it continue the same trace, however long the event waits in the outbox
	telemetry.Inject(ctx, headers)

	_, err = tx.Exec(ctx, insertEvent,
		envelope.EventID, aggregateType, envelope.AggregateID, envelope.Type, payload, headers)
	if err != nil {
		return fmt.Errorf("failed to store outbox event: %w", err)
	}

	// The relay finds the event only once it is committed, which is when the hook runs
	aftercommit.Do(ctx, func(context.Context) { committed.wake() })

	return nil
}
