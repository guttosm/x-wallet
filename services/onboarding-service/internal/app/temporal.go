package app

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/config"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/temporal"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// temporalDialRetry is the pause between two attempts to reach the Temporal server at start.
const temporalDialRetry = 2 * time.Second

// temporalPinger checks the Temporal server for the readiness probe.
type temporalPinger struct{ client client.Client }

func (p temporalPinger) Ping(ctx context.Context) error {
	_, err := p.client.CheckHealth(ctx, &client.CheckHealthRequest{})
	return err
}

// startTemporal connects to Temporal, waiting for it as for the broker, and runs the worker of the
// onboarding workflow and its activities in this service.
func startTemporal(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, resources *bootstrap.Resources) (*temporal.Engine, temporalPinger, error) {
	options := client.Options{
		HostPort:  cfg.TemporalAddress,
		Namespace: cfg.TemporalNamespace,
		Logger:    log.NewStructuredLogger(slog.Default()),
	}

	waitCtx, cancel := context.WithTimeout(ctx, bootstrap.BrokerWait)
	defer cancel()

	var (
		c   client.Client
		err error
	)

	for {
		start := time.Now()

		if c, err = client.DialContext(waitCtx, options); err == nil {
			break
		}

		temporal.LogFailure(ctx, "connect", start, err)

		select {
		case <-waitCtx.Done():
			return nil, temporalPinger{}, fmt.Errorf("temporal at %s: %w", cfg.TemporalAddress, err)
		case <-time.After(temporalDialRetry):
		}
	}

	resources.Add(c.Close)

	w := worker.New(c, temporal.TaskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(temporal.Onboarding, workflow.RegisterOptions{Name: temporal.WorkflowName})
	w.RegisterActivity(&temporal.Activities{Pool: pool})

	if err := w.Start(); err != nil {
		return nil, temporalPinger{}, fmt.Errorf("failed to start the Temporal worker: %w", err)
	}

	resources.Add(w.Stop)

	return temporal.NewEngine(c, cfg.StepTimeout, cfg.MaxAttempts), temporalPinger{client: c}, nil
}
