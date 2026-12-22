package app

import (
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/notification-service/internal/service"
	"github.com/jackc/pgx/v5/pgxpool"
)

// consumedTopics are the end of the onboardings and of the transfers.
func consumedTopics() []string {
	return []string{events.Topic(events.AggregateOnboarding), events.Topic(events.AggregateTransfer)}
}

// NewEventHandler builds the consumer of the events: each one handled once through the inbox,
// retried with backoff, and dead-lettered when it cannot be handled.
func NewEventHandler(pool *pgxpool.Pool, notifier *service.Notifier, deadLetters messaging.Publisher, policy retry.Policy) (messaging.Handler, error) {
	return retry.Handler(inbox.Handler(pool, service.ConsumerName, notifier.Handle), deadLetters, policy)
}
