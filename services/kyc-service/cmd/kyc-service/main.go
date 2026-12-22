// Command kyc-service answers the KYC step of the onboarding saga: a mock document check of the
// customer, with results that can be predicted from the CPF.
package main

import (
	"context"
	"os"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/app"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/config"
)

const serviceName = "kyc-service"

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
