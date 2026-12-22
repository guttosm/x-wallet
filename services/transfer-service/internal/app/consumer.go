package app

import (
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/jackc/pgx/v5/pgxpool"
)

// consumedTopics are the topics with the events this service reacts to: the decisions of the
// fraud-service and the steps of the ledger-service.
func consumedTopics() []string {
	return []string{
		events.Topic(events.AggregateFraud),
		events.Topic(events.AggregateLedger),
	}
}

// NewSagaHandler builds the handler for the events of the transfer saga.
//
//   - Each event is handled in a transaction of its own, which also records that it was handled
//     (the inbox), so an event delivered twice is applied once.
//   - A failure that may pass, such as the database being briefly unavailable, is tried again with
//     a backoff.
//   - An event that cannot be applied, and never will be, goes to the dead-letter topic of the
//     topic it came from, and the consumer moves on. See service.ApplyEvent for which those are.
func NewSagaHandler(
	pool *pgxpool.Pool,
	transfers service.TransferService,
	deadLetters messaging.Publisher,
	policy retry.Policy,
) (messaging.Handler, error) {
	return retry.Handler(inbox.Handler(pool, service.ConsumerName, transfers.ApplyEvent), deadLetters, policy)
}
