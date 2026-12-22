package stack

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5"
)

const (
	// postgresAddress is where the PostgreSQL of the stack listens on the host.
	postgresAddress = "127.0.0.1:5432"

	// divergenceMessage is what the reconciliation of the ledger logs when the books are wrong
	// (docs/ledger.md).
	divergenceMessage = "Ledger reconciliation diverged"

	// reportedSagas is how many transfers in flight an error names.
	reportedSagas = 5
)

// The checks below are the ones the reconciliation of the ledger-service makes
// (internal/postgres/reconciliation_repository.go), asked the other way round: each query returns
// what is wrong, and nothing when the books are sound.
const (
	// The credits minus the debits of every posting are zero in each currency.
	selectUnbalancedCurrencies = `
SELECT currency, SUM(CASE side WHEN 'CREDIT' THEN amount ELSE -amount END)::BIGINT
FROM postings
GROUP BY currency
HAVING SUM(CASE side WHEN 'CREDIT' THEN amount ELSE -amount END) <> 0
ORDER BY currency`

	// The sagas in flight: debited, and neither credited nor reversed.
	selectInFlightSagas = `
SELECT d.saga_id::TEXT
FROM journal_entries AS d
WHERE d.step = 'DEBIT'
  AND NOT EXISTS (
      SELECT 1
      FROM journal_entries AS closing
      WHERE closing.saga_id = d.saga_id
        AND closing.step IN ('CREDIT', 'REVERSAL')
  )
ORDER BY d.created_at, d.saga_id`

	// The transit accounts that hold money.
	selectTransitBalances = `
SELECT account_id, balance
FROM account_balances
WHERE account_id LIKE 'transit:%' AND balance <> 0
ORDER BY account_id`

	// The events a service stored and did not publish yet.
	countPendingEvents = `SELECT count(*) FROM outbox WHERE published_at IS NULL`
)

// databases names the database each service owns. The login and its password have the same name
// (deploy/postgres/databases.sql).
var databases = map[Service]string{
	TransferService:   "transfer",
	FraudService:      "fraud",
	LedgerService:     "ledger",
	OnboardingService: "onboarding",
	KYCService:        "kyc",
	IdentityService:   "identity",
	WalletService:     "wallet",
}

// DatabaseURL returns the URL of the database a service owns, as the host reaches it.
//
// It is for what the APIs cannot answer, such as the outbox of a service. Read with it, and leave
// the writing to the services.
//
// It fails if the service has no database.
func DatabaseURL(service Service) (string, error) {
	name, known := databases[service]
	if !known {
		return "", fmt.Errorf("%s has no database", service)
	}

	database := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(name, name),
		Host:     postgresAddress,
		Path:     "/" + name,
		RawQuery: "sslmode=disable",
	}

	return database.String(), nil
}

// SoundBooks waits until the stack is at rest with sound books, and fails if it does not get there.
//
//   - The books are sound when, in the ledger database, the postings of each currency sum to zero,
//     no transfer is between its debit and its credit or reversal, and every transit account holds
//     zero; and when the outbox of every service that publishes has no event waiting to be published.
//     The ledger numbers are read in one snapshot.
//   - A saga that is still running is not a failure yet, so the checks are repeated until they all
//     hold or the context ends. It is meant for the end of a scenario, once the transfers it
//     started are final.
//   - Then the ledger logs written since New are searched for "Ledger reconciliation diverged", the
//     alert of the reconciliation job. With the default RECONCILIATION_INTERVAL of one minute the
//     job may not have run since the scenario: the queries above are the proof, and the log only
//     adds what the job saw on the way.
//   - ctx: the context for the operation. The wait ends with it.
//
// The error lists everything that is wrong, and is nil when the books are sound.
func (s *Stack) SoundBooks(ctx context.Context) error {
	if err := poll(ctx, inspectBooks); err != nil {
		return fmt.Errorf("the books are not sound: %w", err)
	}

	logs, err := s.Logs(ctx, LedgerService, s.created)
	if err != nil {
		return err
	}

	var alerts []string

	for line := range strings.Lines(logs) {
		if strings.Contains(line, divergenceMessage) {
			alerts = append(alerts, strings.TrimSpace(line))
		}
	}

	if len(alerts) > 0 {
		return fmt.Errorf("the reconciliation of the ledger reported a divergence:\n%s", strings.Join(alerts, "\n"))
	}

	return nil
}

// inspectBooks makes every check once and returns what does not hold.
func inspectBooks(ctx context.Context) error {
	problems, err := inspectLedger(ctx)
	if err != nil {
		return err
	}

	for _, service := range publishers {
		pending, err := pendingEvents(ctx, service)
		if err != nil {
			return err
		}

		if pending > 0 {
			problems = append(problems, fmt.Errorf("the outbox of the %s has %d events waiting to be published", service, pending))
		}
	}

	return errors.Join(problems...)
}

// inspectLedger reads the books in one snapshot and returns what is wrong with them. The second
// error is for a snapshot that cannot be read, which says nothing about the books.
func inspectLedger(ctx context.Context) ([]error, error) {
	conn, err := connect(ctx, LedgerService)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("failed to open a snapshot of the ledger: %w", err)
	}
	// Nothing is written, so the snapshot is simply let go
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	var (
		problems []error
		name     string
		amount   int64
	)

	rows, err := tx.Query(ctx, selectUnbalancedCurrencies)
	if err != nil {
		return nil, fmt.Errorf("failed to query the sum of the postings: %w", err)
	}

	_, err = pgx.ForEachRow(rows, []any{&name, &amount}, func() error {
		problems = append(problems, fmt.Errorf("the postings in %s sum to %d, not to zero", name, amount))

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read the sum of the postings: %w", err)
	}

	rows, err = tx.Query(ctx, selectInFlightSagas)
	if err != nil {
		return nil, fmt.Errorf("failed to query the sagas in flight: %w", err)
	}

	inFlight, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("failed to read the sagas in flight: %w", err)
	}

	if len(inFlight) > 0 {
		// Their money is in the transit accounts, so those are not zero either
		return append(problems, fmt.Errorf("%d transfers were debited and neither credited nor reversed, starting with %s",
			len(inFlight), strings.Join(inFlight[:min(len(inFlight), reportedSagas)], ", "))), nil
	}

	rows, err = tx.Query(ctx, selectTransitBalances)
	if err != nil {
		return nil, fmt.Errorf("failed to query the transit balances: %w", err)
	}

	_, err = pgx.ForEachRow(rows, []any{&name, &amount}, func() error {
		problems = append(problems, fmt.Errorf("%s holds %d with no transfer in flight", name, amount))

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read the transit balances: %w", err)
	}

	return problems, nil
}

// pendingEvents counts the events a service stored in its outbox and did not publish yet.
func pendingEvents(ctx context.Context, service Service) (int64, error) {
	conn, err := connect(ctx, service)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()

	var pending int64
	if err := conn.QueryRow(ctx, countPendingEvents).Scan(&pending); err != nil {
		return 0, fmt.Errorf("failed to count the pending events of the %s: %w", service, err)
	}

	return pending, nil
}

// connect opens a connection to the database of a service.
func connect(ctx context.Context, service Service) (*pgx.Conn, error) {
	databaseURL, err := DatabaseURL(service)
	if err != nil {
		return nil, err
	}

	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to the database of the %s: %w", service, err)
	}

	return conn, nil
}
