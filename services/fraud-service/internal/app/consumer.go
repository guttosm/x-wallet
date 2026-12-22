package app

import (
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/service"
	"github.com/jackc/pgx/v5/pgxpool"
)

// consumedTopics are the topics with the events this service reacts to: the transfers the
// transfer-service accepted.
func consumedTopics() []string {
	return []string{
		events.Topic(events.AggregateTransfer),
	}
}

// NewSagaHandler builds the handler for the events of the transfer saga.
//
//   - Each event is handled in a transaction of its own, which also records that it was handled
//     (the inbox), so a transfer announced twice is checked, and counted, once.
//   - A failure that may pass, such as the database being briefly unavailable, is tried again with
//     a backoff.
//   - An event that cannot be handled, and never will be, goes to the dead-letter topic of the
//     topic it came from, and the consumer moves on. See service.Evaluate for which those are.
func NewSagaHandler(
	pool *pgxpool.Pool,
	fraud service.FraudService,
	deadLetters messaging.Publisher,
	policy retry.Policy,
) (messaging.Handler, error) {
	return retry.Handler(inbox.Handler(pool, service.ConsumerName, fraud.Evaluate), deadLetters, policy)
}
