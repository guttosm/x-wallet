package app

import (
	"context"
	"log/slog"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/config"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/reconciliation"
	"github.com/jackc/pgx/v5/pgxpool"
)

// startReconciliation wires the reconciliation of the ledger and runs it in the background.
//
//   - The books are checked once right away and then on every interval. What is found is written to
//     the log, where the alerts are read from.
//   - An interval of zero starts nothing.
//
// The returned function stops the reconciliation and waits for the pass in progress to end.
func startReconciliation(pool *pgxpool.Pool, cfg *config.Config) (stop func()) {
	reconciler := reconciliation.NewReconciler(
		postgres.NewReconciliationRepository(pool),
		reconciliation.NewLogAlerter(slog.Default()),
		cfg.ReconciliationInterval,
		cfg.ReconciliationStuckAfter,
	)

	return reconciler.Start(context.Background())
}
