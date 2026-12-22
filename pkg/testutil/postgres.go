// Package testutil holds helpers shared by the integration tests of the modules.
package testutil

import (
	"context"
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/database"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

const (
	// postgresImage is the same image the docker-compose stack runs.
	postgresImage = "postgres:17-alpine"

	// postgresMaxConnections is raised from the default of 100: one server holds the pools of
	// every parallel test of every test binary of the run.
	postgresMaxConnections = "1000"
)

// The PostgreSQL container of a test session. Go runs each package as a binary of its own, so the
// container carries the session id in its name: the first binary that asks for a database creates
// it, the other binaries of the same `go test` run find it by name and reuse it, and Ryuk removes
// it when the run ends. Each test still gets a database of its own inside it.
var (
	postgresOnce sync.Once
	postgresURL  string
	errPostgres  error

	// databases numbers the databases this binary creates, and databasePrefix keeps them apart
	// from those of the other binaries sharing the container.
	databases      atomic.Int64
	databasePrefix = "test_" + uuid.NewString()[:8]
)

// NewPostgresPool creates an empty database and returns a pool connected to it.
//
//   - Skips the test in short mode, since it needs Docker.
//   - The database is empty and belongs to the test alone, so tests can run in parallel. The test
//     applies the schema it needs.
//   - The pool is closed and the database dropped when the test ends.
func NewPostgresPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	pool, err := database.ConnectPostgresContext(context.Background(), NewPostgresURL(t))
	require.NoError(t, err, "Failed to connect to PostgreSQL")
	t.Cleanup(pool.Close)

	return pool
}

// NewPostgresURL creates an empty database and returns the URL to connect to it.
//
//   - Skips the test in short mode, since it needs Docker.
//   - One PostgreSQL container serves every test binary of the `go test` run. It starts with the
//     first test that needs it, and Testcontainers removes it once the run ends.
//   - Each call creates a database of its own, dropped when the test ends.
func NewPostgresURL(t *testing.T) string {
	t.Helper()

	if testing.Short() {
		t.Skip("Skipping test that needs Docker in short mode")
	}

	postgresOnce.Do(func() {
		errPostgres = retryOnReaperRace(func() error {
			startPostgres()
			return errPostgres
		})
	})
	require.NoError(t, errPostgres, "Failed to start PostgreSQL container")

	ctx := context.Background()
	name := fmt.Sprintf("%s_%d", databasePrefix, databases.Add(1))

	admin, err := pgx.Connect(ctx, postgresURL)
	require.NoError(t, err, "Failed to connect to PostgreSQL")
	defer func() { _ = admin.Close(ctx) }()

	_, err = admin.Exec(ctx, "CREATE DATABASE "+name)
	require.NoError(t, err, "Failed to create the database of the test")

	t.Cleanup(func() { dropDatabase(t, name) })

	databaseURL, err := url.Parse(postgresURL)
	require.NoError(t, err, "Failed to parse the connection string")
	databaseURL.Path = "/" + name

	return databaseURL.String()
}

// startPostgres starts, or finds and reuses, the container shared by the test session.
func startPostgres() {
	ctx := context.Background()

	// Binaries resolve the same name only within their `go test` run: the session id comes from
	// the process that started them. A run never reuses the container of an earlier one, whose
	// Ryuk could remove it at any moment.
	containerName := "x-wallet-tests-" + testcontainers.SessionID()[:12]

	postgresC, err := postgres.Run(ctx, postgresImage,
		postgres.WithDatabase("test_db"),
		postgres.WithUsername("test"),
		postgres.WithPassword("test"),
		postgres.BasicWaitStrategies(),
		testcontainers.WithCmdArgs("-c", "max_connections="+postgresMaxConnections),
		testcontainers.WithReuseByName(containerName),
	)
	if err != nil {
		_ = testcontainers.TerminateContainer(postgresC)
		errPostgres = err

		return
	}

	postgresURL, errPostgres = postgresC.ConnectionString(ctx, "sslmode=disable")
}

// dropDatabase removes the database of a test that ended. Connections a test left open are closed.
func dropDatabase(t *testing.T, name string) {
	t.Helper()

	// The context of the test is already cancelled when its cleanups run
	ctx := context.Background()

	admin, err := pgx.Connect(ctx, postgresURL)
	if err != nil {
		t.Logf("Failed to connect to drop database %s: %v", name, err)
		return
	}
	defer func() { _ = admin.Close(ctx) }()

	if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
		t.Logf("Failed to drop database %s: %v", name, err)
	}
}
