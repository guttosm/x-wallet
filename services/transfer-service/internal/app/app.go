// Package app wires the transfer-service dependencies together.
package app

import (
	"context"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/messaging/kafka"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/config"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/live"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/timeout"
	"github.com/guttosm/x-wallet/services/transfer-service/migrations"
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
	// The brokers do not create topics on demand. The service needs the topic of the events it
	// publishes, the topics it reads, so that it can start before the services that write to them,
	// and the dead-letter topic of each topic it reads.
	consumed := consumedTopics()
	topics := append([]string{events.Topic(service.AggregateType)}, messaging.WithDeadLetterTopics(consumed...)...)

	cluster := kafka.Cluster{Brokers: cfg.KafkaBrokers, TLS: cfg.KafkaTLS}
	if err := kafka.EnsureTopicsWithin(ctx, cluster, bootstrap.TopicPartitions, bootstrap.BrokerWait, topics...); err != nil {
		return nil, err
	}

	publisher, err := kafka.NewPublisher(cluster)
	if err != nil {
		return nil, err
	}
	resources.Add(publisher.Close)

	subscriber, err := kafka.NewSubscriber(cluster, service.ConsumerName, consumed...)
	if err != nil {
		return nil, err
	}
	resources.Add(subscriber.Close)

	// --- Transfers
	transfers := service.NewTransferService(postgres.NewTransferRepository(pool))

	sagaHandler, err := NewSagaHandler(pool, transfers, publisher, retry.DefaultPolicy())
	if err != nil {
		return nil, err
	}

	// --- Outbox relay and saga consumer
	stopWatching, err := kafka.WatchDeadLetters(cluster, consumed...)
	if err != nil {
		return nil, err
	}
	resources.Add(stopWatching)

	resources.Add(outbox.NewRelay(pool, publisher).Start())
	resources.Add(bootstrap.StartCleanup(pool, outbox.DeletePublished, inbox.DeleteProcessed, idempotency.DeleteExpired))
	resources.Add(timeout.NewWatchdog(postgres.NewReviewRepository(pool), cfg.WatchdogInterval, cfg.TransferSLA).Start(context.Background()))
	resources.Add(messaging.Consume(subscriber, sagaHandler, bootstrap.ConsumerRestartDelay))

	// The streams of the API wake on the changes of transfers
	hub := live.NewHub(pool)
	resources.Add(hub.Start())

	// --- HTTP Handler and Router
	healthHandler := health.NewHandler(
		health.Dependency{Name: "database", Pinger: pool},
		health.Dependency{Name: "broker", Pinger: publisher},
	)

	verifier, err := auth.NewVerifier(ctx, cfg.AuthIssuer, cfg.AuthJWKSURL)
	if err != nil {
		return nil, err
	}

	return httpapi.NewRouter(
		healthHandler,
		httpapi.NewHandler(transfers).WithUpdates(hub),
		httpapi.Idempotent(pool),
		auth.Guard(verifier),
	), nil
}
