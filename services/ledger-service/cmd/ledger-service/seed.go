package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/config"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/seed"
	"github.com/guttosm/x-wallet/services/ledger-service/migrations"
)

// seedTimeout is how long the seed may take, from the first query to the commit.
const seedTimeout = 30 * time.Second

// seedMain is the body of the main function when the program is started to seed the database.
//
//   - Installs the JSON logger and watches SIGINT and SIGTERM, so a seed that waits for the
//     database can be interrupted.
//   - It never ends the process: the exit code is returned, for main to pass to os.Exit once
//     everything here is done.
func seedMain() int {
	logger.Setup(serviceName)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := runSeed(ctx); err != nil {
		slog.Error("Seed failed", "error", err)
		return 1
	}

	return 0
}

// runSeed opens the demo accounts of the ledger and deposits their initial balances.
//
//   - Loads the configuration of the service, which must be valid as a whole, as it is in the
//     container of the service. Of it, the seed uses the database and the log level.
//   - Connects to the database of the service and applies the pending migrations, so the seed also
//     works before the service started for the first time. It does not need Kafka.
//   - The seed is one transaction and changes nothing when run again (seed.Run).
//
// It fails if the configuration is not valid, the database is unreachable, a migration fails or the
// seed fails.
func runSeed(ctx context.Context) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	// The logger is already installed: this only applies the level of the configuration
	logger.Setup(serviceName, logger.WithLevel(cfg.LogLevel))

	pool, err := bootstrap.OpenDatabase(ctx, cfg.DatabaseURL, migrations.FS)
	if err != nil {
		return fmt.Errorf("failed to open the database: %w", err)
	}
	defer pool.Close()

	ctx, cancel := context.WithTimeout(ctx, seedTimeout)
	defer cancel()

	results, err := seed.Run(ctx, pool, postgres.NewLedgerRepository(), time.Now())
	if err != nil {
		return err
	}

	var created, deposits int

	for _, result := range results {
		if result.Created {
			created++
		}

		if result.Deposited > 0 {
			deposits++
		}
	}

	slog.Info("Seed finished",
		"accounts", len(results),
		"accounts_created", created,
		"accounts_existing", len(results)-created,
		"deposits_made", deposits,
	)

	return nil
}
