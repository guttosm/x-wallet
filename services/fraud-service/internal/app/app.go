// Package app wires the fraud-service dependencies together.
package app

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/messaging/kafka"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/config"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/service"
	"github.com/guttosm/x-wallet/services/fraud-service/migrations"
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
	// --- Fraud rules
	// Checked before anything is opened: a service with a limit of zero would reject every transfer.
	limits, err := LimitsFromConfig(cfg)
	if err != nil {
		return nil, err
	}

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

	// --- Fraud check
	fraudService := service.NewFraudService(postgres.NewDecisionRepository(), limits)
	if cfg.Faults.Enabled() {
		slog.WarnContext(ctx, "Fraud check faults injected: for chaos tests only",
			"latency", cfg.Faults.Latency.String(), "error_rate", cfg.Faults.ErrorRate)

		fraudService = service.WithFaults(fraudService, cfg.Faults)
	}

	sagaHandler, err := NewSagaHandler(pool, fraudService, publisher, retry.DefaultPolicy())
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
	resources.Add(bootstrap.StartCleanup(pool, outbox.DeletePublished, inbox.DeleteProcessed))
	resources.Add(messaging.Consume(subscriber, sagaHandler, bootstrap.ConsumerRestartDelay))

	// --- HTTP Handler and Router
	healthHandler := health.NewHandler(
		health.Dependency{Name: "database", Pinger: pool},
		health.Dependency{Name: "broker", Pinger: publisher},
	)

	return httpapi.NewRouter(healthHandler), nil
}

// LimitsFromConfig reads the thresholds of the fraud rules from the configuration.
//
// The error names the variables to look at, if a threshold is not greater than zero.
func LimitsFromConfig(cfg *config.Config) (entity.Limits, error) {
	limits, err := entity.NewLimits(cfg.MaxTransferAmount, cfg.DailyLimit, cfg.VelocityMaxTransfers, cfg.VelocityWindow)
	if err != nil {
		return entity.Limits{}, fmt.Errorf("%w (check FRAUD_MAX_TRANSFER_AMOUNT, FRAUD_DAILY_LIMIT, "+
			"FRAUD_VELOCITY_MAX_TRANSFERS and FRAUD_VELOCITY_WINDOW)", err)
	}

	return limits, nil
}
