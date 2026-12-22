package app

import (
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/identity-service/internal/service"
	"github.com/jackc/pgx/v5/pgxpool"
)

// consumedTopics are the commands of the onboarding, and the wallets it opened.
func consumedTopics() []string {
	return []string{events.Topic(events.AggregateOnboarding), events.Topic(events.AggregateWallet)}
}

// NewEventHandler builds the consumer of the events: each one handled once through the inbox,
// retried with backoff while Keycloak is unreachable, and dead-lettered when it cannot be handled.
func NewEventHandler(pool *pgxpool.Pool, identities service.IdentityService, deadLetters messaging.Publisher, policy retry.Policy) (messaging.Handler, error) {
	apply := inbox.Handler(pool, service.ConsumerName, identities.Handle)

	return retry.Handler(apply, deadLetters, policy)
}
