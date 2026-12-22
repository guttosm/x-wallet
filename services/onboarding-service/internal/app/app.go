// Package app wires the onboarding-service.
package app

import (
	"context"
	"log/slog"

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
	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/config"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/service"
	"github.com/guttosm/x-wallet/services/onboarding-service/migrations"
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
	topics := append([]string{events.Topic(events.AggregateOnboarding)}, messaging.WithDeadLetterTopics(consumed...)...)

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

	engine, err := saga.NewEngine(service.Definition(cfg.StepTimeout, cfg.MaxAttempts))
	if err != nil {
		return nil, err
	}

	var (
		options    []service.Option
		dependents = []health.Dependency{
			{Name: "database", Pinger: pool},
			{Name: "broker", Pinger: publisher},
		}
	)

	// The same onboarding as a Temporal workflow, when a Temporal server is configured
	if cfg.TemporalAddress != "" {
		temporalEngine, pinger, err := startTemporal(ctx, cfg, pool, resources)
		if err != nil {
			return nil, err
		}

		options = append(options, service.WithTemporal(temporalEngine))
		dependents = append(dependents, health.Dependency{Name: "temporal", Pinger: pinger})
	}

	onboardings := service.NewOnboardingService(pool, engine, options...)

	stepHandler, err := NewStepHandler(pool, onboardings, publisher, retry.DefaultPolicy())
	if err != nil {
		return nil, err
	}

	stopWatching, err := kafka.WatchDeadLetters(cluster, consumed...)
	if err != nil {
		return nil, err
	}
	resources.Add(stopWatching)

	resources.Add(outbox.NewRelay(pool, publisher).Start())
	resources.Add(bootstrap.StartCleanup(pool, outbox.DeletePublished, inbox.DeleteProcessed, idempotency.DeleteExpired))
	resources.Add(messaging.Consume(subscriber, stepHandler, bootstrap.ConsumerRestartDelay))
	resources.Add(bootstrap.Every("onboarding deadlines", cfg.DeadlineInterval, cfg.StepTimeout, func(ctx context.Context) error {
		expired, err := onboardings.Expire(ctx)
		if expired > 0 {
			slog.InfoContext(ctx, "Onboarding deadlines handled", "sagas", expired)
		}

		return err
	}))

	verifier, err := auth.NewVerifier(ctx, cfg.AuthIssuer, cfg.AuthJWKSURL)
	if err != nil {
		return nil, err
	}

	healthHandler := health.NewHandler(dependents...)

	return httpapi.NewRouter(
		healthHandler,
		httpapi.NewHandler(onboardings),
		httpapi.Idempotent(pool),
		auth.Guard(verifier, auth.RoleAdmin),
	), nil
}
