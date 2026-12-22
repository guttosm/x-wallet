package app

import (
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/service"
	"github.com/jackc/pgx/v5/pgxpool"
)

// consumedTopics are the topics the answers of the steps arrive on.
func consumedTopics() []string {
	return []string{
		events.Topic(events.AggregateKYC),
		events.Topic(events.AggregateIdentity),
		events.Topic(events.AggregateWallet),
	}
}

// NewStepHandler builds the consumer of the answers of the steps.
//
// Each answer is applied once, through the inbox, in the transaction that advances the saga and
// writes its next command. A concurrent update of the saga is retried.
func NewStepHandler(
	pool *pgxpool.Pool,
	onboardings service.OnboardingService,
	deadLetters messaging.Publisher,
	policy retry.Policy,
) (messaging.Handler, error) {
	return retry.Handler(inbox.Handler(pool, service.ConsumerName, onboardings.ApplyEvent), deadLetters, policy)
}
