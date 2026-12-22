// Package app wires the notification-service.
package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/messaging/kafka"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/notification-service/internal/config"
	"github.com/guttosm/x-wallet/services/notification-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/notification-service/internal/service"
	"github.com/guttosm/x-wallet/services/notification-service/migrations"
)

// sendTimeout bounds one pass of the sender.
const sendTimeout = time.Minute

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

	cluster := kafka.Cluster{Brokers: cfg.KafkaBrokers, TLS: cfg.KafkaTLS}
	if err := kafka.EnsureTopicsWithin(ctx, cluster, bootstrap.TopicPartitions, bootstrap.BrokerWait, messaging.WithDeadLetterTopics(consumed...)...); err != nil {
		return nil, err
	}

	// The publisher only carries dead letters: this service announces nothing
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

	mailer, err := newMailer(ctx, cfg)
	if err != nil {
		return nil, err
	}

	notifier := service.NewNotifier(pool, mailer)

	handler, err := NewEventHandler(pool, notifier, publisher, retry.DefaultPolicy())
	if err != nil {
		return nil, err
	}

	stopWatching, err := kafka.WatchDeadLetters(cluster, consumed...)
	if err != nil {
		return nil, err
	}
	resources.Add(stopWatching)

	if unregister, err := registerQueueGauge(pool); err != nil {
		slog.WarnContext(ctx, "E-mail queue gauge unavailable", "error", err)
	} else {
		resources.Add(unregister)
	}

	resources.Add(messaging.Consume(subscriber, handler, bootstrap.ConsumerRestartDelay))
	resources.Add(bootstrap.StartCleanup(pool, inbox.DeleteProcessed))
	resources.Add(bootstrap.Every("e-mail sender", cfg.SendInterval, sendTimeout, func(ctx context.Context) error {
		_, err := notifier.SendPending(ctx)
		return err
	}))

	return httpapi.NewRouter(health.NewHandler(
		health.Dependency{Name: "database", Pinger: pool},
		health.Dependency{Name: "broker", Pinger: publisher},
	)), nil
}
