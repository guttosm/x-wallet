package app

import (
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/service"
	"github.com/jackc/pgx/v5/pgxpool"
)

// consumedTopics carry the commands of the onboarding saga.
func consumedTopics() []string {
	return []string{events.Topic(events.AggregateOnboarding)}
}

// NewCommandHandler builds the consumer of the commands of the onboarding saga: each one is
// handled once through the inbox, retried with backoff, and dead-lettered when it cannot be.
func NewCommandHandler(pool *pgxpool.Pool, wallets service.WalletService, deadLetters messaging.Publisher, policy retry.Policy) (messaging.Handler, error) {
	return retry.Handler(inbox.Handler(pool, service.ConsumerName, wallets.Handle), deadLetters, policy)
}
