// Package app wires the ledger-service dependencies together.
package app

import (
	"context"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/messaging/kafka"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/config"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
	"github.com/guttosm/x-wallet/services/ledger-service/migrations"
)

// New opens everything the service needs and returns it ready to serve.
//
//   - ctx: cancelled when the process must stop, so the wait for the database and the broker ends
//     with it.
//
// The Cleanup of the returned app releases what was opened, in reverse order. On error, what was
// already opened is released.
func New(ctx context.Context, cfg *config.Config) (*bootstrap.App, error) {
	var resources bootstrap.Resources

	router, err := wire(ctx, cfg, &resources)
	if err != nil {
		resources.Close()
		return nil, err
	}

	return &bootstrap.App{Handler: router, Port: cfg.ServerPort, Cleanup: resources.Close}, nil
}

// wire opens the dependencies of the service and connects them.
//
//   - ctx: cancelled when the process must stop.
//
// On error, the caller releases the resources.
func wire(ctx context.Context, cfg *config.Config, resources *bootstrap.Resources) (*gin.Engine, error) {
	// --- PostgreSQL setup and database migrations
	pool, err := bootstrap.OpenDatabase(ctx, cfg.DatabaseURL, migrations.FS)
	if err != nil {
		return nil, err
	}
	resources.Add(pool.Close)

	// --- Kafka setup
	// The brokers do not create topics on demand. The service needs the topics it reads, so that
	// it can start before the services that write to them, and the dead-letter topic of each.
	// The topic it publishes, wallet.ledger.events, is one of the topics it reads: reacting to
	// its own AccountDebited and CreditFailed is the choreography, so the list already covers it.
	consumed := append(append(transferTopics(), sagaTopics()...), walletTopics()...)
	topics := messaging.WithDeadLetterTopics(consumed...)

	cluster := kafka.Cluster{Brokers: cfg.KafkaBrokers, TLS: cfg.KafkaTLS}
	if err := kafka.EnsureTopicsWithin(ctx, cluster, bootstrap.TopicPartitions, bootstrap.BrokerWait, topics...); err != nil {
		return nil, err
	}

	publisher, err := kafka.NewPublisher(cluster)
	if err != nil {
		return nil, err
	}
	resources.Add(publisher.Close)

	// Two consumer groups: the one recording transfers must keep moving while the saga handler
	// retries a FraudApproved whose TransferRequested it is still waiting for.
	transferSubscriber, err := kafka.NewSubscriber(cluster, service.TransferConsumerName, transferTopics()...)
	if err != nil {
		return nil, err
	}
	resources.Add(transferSubscriber.Close)

	sagaSubscriber, err := kafka.NewSubscriber(cluster, service.SagaConsumerName, sagaTopics()...)
	if err != nil {
		return nil, err
	}
	resources.Add(sagaSubscriber.Close)

	// The accounts of the wallets are opened and blocked by the wallet-service
	walletSubscriber, err := kafka.NewSubscriber(cluster, service.WalletConsumerName, walletTopics()...)
	if err != nil {
		return nil, err
	}
	resources.Add(walletSubscriber.Close)

	// --- Ledger repository and service
	ledgerRepo := postgres.NewLedgerRepository()
	ledgerService := service.NewLedgerService(ledgerRepo)

	transferHandler, err := NewTransferHandler(pool, ledgerService, publisher, retry.DefaultPolicy())
	if err != nil {
		return nil, err
	}

	sagaHandler, err := NewSagaHandler(pool, ledgerService, publisher, retry.DefaultPolicy())
	if err != nil {
		return nil, err
	}

	walletHandler, err := NewWalletHandler(pool, service.NewWalletAccounts(ledgerRepo), publisher, retry.DefaultPolicy())
	if err != nil {
		return nil, err
	}

	// --- Outbox relay and saga consumers
	stopWatching, err := kafka.WatchDeadLetters(cluster, consumed...)
	if err != nil {
		return nil, err
	}
	resources.Add(stopWatching)

	resources.Add(outbox.NewRelay(pool, publisher).Start())
	resources.Add(bootstrap.StartCleanup(pool, outbox.DeletePublished, inbox.DeleteProcessed))
	resources.Add(messaging.Consume(transferSubscriber, transferHandler, bootstrap.ConsumerRestartDelay))
	resources.Add(messaging.Consume(sagaSubscriber, sagaHandler, bootstrap.ConsumerRestartDelay))
	resources.Add(messaging.Consume(walletSubscriber, walletHandler, bootstrap.ConsumerRestartDelay))

	// --- Ledger reconciliation
	resources.Add(startReconciliation(pool, cfg))

	// --- HTTP Handler and Router
	healthHandler := health.NewHandler(
		health.Dependency{Name: "database", Pinger: pool},
		health.Dependency{Name: "broker", Pinger: publisher},
	)

	verifier, err := auth.NewVerifier(ctx, cfg.AuthIssuer, cfg.AuthJWKSURL)
	if err != nil {
		return nil, err
	}

	accountQueryService := service.NewAccountQueryService(postgres.NewAccountQueryRepository(pool))

	return httpapi.NewRouter(healthHandler, httpapi.NewHandler(accountQueryService), auth.Guard(verifier)), nil
}
