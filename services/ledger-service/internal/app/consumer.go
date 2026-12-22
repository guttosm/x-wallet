package app

import (
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
	"github.com/jackc/pgx/v5/pgxpool"
)

// transferTopics are the topics with the transfers the saga will move: FraudApproved carries
// only the transfer_id, so the accounts and the amount come from TransferRequested.
func transferTopics() []string {
	return []string{
		events.Topic(events.AggregateTransfer),
	}
}

// sagaTopics are the topics with the events that ask the ledger for a step: the decisions of
// the fraud-service, and the events this service itself publishes, which is the choreography
// (ADR-0011): AccountDebited asks for the credit and CreditFailed for the reversal.
func sagaTopics() []string {
	return []string{
		events.Topic(events.AggregateFraud),
		events.Topic(events.AggregateLedger),
	}
}

// NewTransferHandler builds the handler that records the transfers the saga will move.
//
//   - Each event is handled in a transaction of its own, which also records that it was handled
//     (the inbox), so a transfer announced twice is recorded once.
//   - It runs in a consumer group of its own, apart from the saga handler, so a FraudApproved
//     waiting for its TransferRequested does not block the consumer that is bringing it.
//   - A failure that may pass is tried again with a backoff; an event that can never be recorded
//     goes to the dead-letter topic. See service.RecordTransfer for which those are.
func NewTransferHandler(
	pool *pgxpool.Pool,
	ledger service.LedgerService,
	deadLetters messaging.Publisher,
	policy retry.Policy,
) (messaging.Handler, error) {
	record := inbox.Handler(pool, service.TransferConsumerName, ledger.RecordTransfer)

	return retry.Handler(record, deadLetters, policy)
}

// NewSagaHandler builds the handler for the events that ask the ledger for a step.
//
//   - Each event is handled in a transaction of its own, which also records that it was handled
//     (the inbox), so a step asked for twice is carried out, and announced, once.
//   - A failure that may pass, such as the database being briefly unavailable or a transfer the
//     ledger has not learned yet, is tried again with a backoff.
//   - An event that cannot be handled, and never will be, goes to the dead-letter topic of the
//     topic it came from, and the consumer moves on. See service.ApplyEvent for which those are.
func NewSagaHandler(
	pool *pgxpool.Pool,
	ledger service.LedgerService,
	deadLetters messaging.Publisher,
	policy retry.Policy,
) (messaging.Handler, error) {
	apply := inbox.Handler(pool, service.SagaConsumerName, ledger.ApplyEvent)

	return retry.Handler(apply, deadLetters, policy)
}

// walletTopics are the topics of the wallets, whose accounts the ledger opens and blocks.
func walletTopics() []string {
	return []string{events.Topic(events.AggregateWallet)}
}

// NewWalletHandler builds the handler of the events of the wallet-service.
//
// It returns the handler, idempotent through the inbox.
func NewWalletHandler(pool *pgxpool.Pool, accounts *service.WalletAccounts, deadLetters messaging.Publisher, policy retry.Policy) (messaging.Handler, error) {
	apply := inbox.Handler(pool, service.WalletConsumerName, accounts.Apply)

	return retry.Handler(apply, deadLetters, policy)
}
