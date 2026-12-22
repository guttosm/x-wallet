// Command wallet-service opens the wallet of an onboarded customer, and lets operators
// block and unblock it.
package main

import (
	"context"
	"os"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/app"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/config"
)

const serviceName = "wallet-service"

func main() {
	os.Exit(bootstrap.Main(serviceName, start))
}

// start loads the configuration and wires the service.
func start(ctx context.Context) (*bootstrap.App, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}

	logger.Setup(serviceName, logger.WithLevel(cfg.LogLevel))

	return app.New(ctx, cfg)
}
