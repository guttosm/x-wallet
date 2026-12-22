// Command notification-service e-mails the customers about their onboarding and their transfers,
// each e-mail once.
package main

import (
	"context"
	"os"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/notification-service/internal/app"
	"github.com/guttosm/x-wallet/services/notification-service/internal/config"
)

const serviceName = "notification-service"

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
