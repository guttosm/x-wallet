// Package app wires the kyc-service.
package app

import (
	"context"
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
	"github.com/guttosm/x-wallet/services/kyc-service/internal/config"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/service"
	"github.com/guttosm/x-wallet/services/kyc-service/migrations"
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

func wire(ctx context.Context, cfg *config.Config, resources *bootstrap.Resources) (*gin.Engine, error) {
	pool, err := bootstrap.OpenDatabase(ctx, cfg.DatabaseURL, migrations.FS)
	if err != nil {
		return nil, err
	}
	resources.Add(pool.Close)

	consumed := consumedTopics()
	topics := append([]string{events.Topic(events.AggregateKYC)}, messaging.WithDeadLetterTopics(consumed...)...)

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

	if cfg.Faults.Enabled() || cfg.TimeoutRate > 0 {
		slog.WarnContext(ctx, "KYC provider faults injected: for chaos tests only",
			"error_rate", cfg.Faults.ErrorRate, "timeout_rate", cfg.TimeoutRate)
	}

	checks := service.NewKYCService(postgres.NewCheckRepository(), service.Settings{
		Latency: cfg.CheckLatency, Faults: cfg.Faults, TimeoutRate: cfg.TimeoutRate,
	})

	handler, err := NewCommandHandler(pool, checks, publisher, retry.DefaultPolicy())
	if err != nil {
		return nil, err
	}

	stopWatching, err := kafka.WatchDeadLetters(cluster, consumed...)
	if err != nil {
		return nil, err
	}
	resources.Add(stopWatching)

	resources.Add(outbox.NewRelay(pool, publisher).Start())
	resources.Add(bootstrap.StartCleanup(pool, outbox.DeletePublished, inbox.DeleteProcessed))
	resources.Add(messaging.Consume(subscriber, handler, bootstrap.ConsumerRestartDelay))

	return httpapi.NewRouter(health.NewHandler(
		health.Dependency{Name: "database", Pinger: pool},
		health.Dependency{Name: "broker", Pinger: publisher},
	)), nil
}
