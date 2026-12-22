// Package main is the entrypoint of the ledger-service.
package main

import (
	"context"
	"os"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/app"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/config"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/seed"
)

const serviceName = "ledger-service"

func main() {
	// The image has no psql, so the demo accounts are opened by this binary as well:
	// docker compose run --rm ledger-service seed. It uses the database of the service and exits.
	// bootstrap.Main only knows the healthcheck argument, so the seed is told apart before it.
	if seed.Requested(os.Args) {
		os.Exit(seedMain())
	}

	os.Exit(bootstrap.Main(serviceName, start))
}

// start loads the configuration and wires the service.
func start(ctx context.Context) (*bootstrap.App, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}

	// The logger is already installed: this only applies the level of the configuration
	logger.Setup(serviceName, logger.WithLevel(cfg.LogLevel))

	return app.New(ctx, cfg)
}
