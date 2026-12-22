// Package main is the entrypoint of the fraud-service.
package main

import (
	"context"
	"os"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/app"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/config"
)

const serviceName = "fraud-service"

func main() {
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
