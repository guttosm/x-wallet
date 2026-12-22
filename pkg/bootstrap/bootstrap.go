// Package bootstrap holds what every service does to start and to stop: the entrypoint, the
// settings every service needs, the defaults they share and the release of what they opened.
// What a service is made of stays in the service: this package only carries the plumbing.
package bootstrap

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/server"
	"github.com/guttosm/x-wallet/pkg/telemetry"
)

// telemetryFlushTimeout bounds how long a stopping service waits for its last spans and metrics
// to be exported.
const telemetryFlushTimeout = 5 * time.Second

// App is a service that is wired and ready to serve.
type App struct {
	// The HTTP router of the service.
	Handler http.Handler
	// The port on which the server will run.
	Port string
	// Releases every resource the service opened. Optional.
	Cleanup func()
}

// StartFunc loads the configuration of a service and wires it.
//
// On error, whatever was opened until then must already be released.
type StartFunc func(ctx context.Context) (*App, error)

// Main is the body of the main function of a service: os.Exit(bootstrap.Main(name, start)).
//
//   - Run with the argument "healthcheck", it checks the instance that is already running and does
//     nothing else: the images have no shell, so this is their container healthcheck. It comes
//     first, before the logger and the configuration, since it runs every few seconds.
//   - Otherwise it installs the JSON logger, starts the service and serves until SIGINT or SIGTERM,
//     as Run describes. The signals are watched from before the service starts, so one that comes
//     while it waits for the database or the broker stops it too.
//   - It never ends the process: the exit code is returned, for main to pass to os.Exit once
//     everything here is done.
func Main(service string, start StartFunc) int {
	if server.HealthcheckRequested(os.Args) {
		code, err := server.Healthcheck(os.Getenv("SERVER_PORT"))
		if err != nil {
			// Nothing else to report to if stderr fails: the exit code still says unhealthy.
			_, _ = fmt.Fprintln(os.Stderr, err)
		}

		return code
	}

	logger.Setup(service)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTelemetry, err := telemetry.Setup(ctx, service)
	if err != nil {
		slog.Error("Service failed to set up its telemetry", "error", err)
		return 1
	}

	// Runs after the service stopped, so the spans and metrics of the shutdown are sent too
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), telemetryFlushTimeout)
		defer cancel()

		if err := shutdownTelemetry(flushCtx); err != nil {
			slog.Warn("Telemetry not flushed", "error", err)
		}
	}()

	if err := Run(ctx, start); err != nil {
		slog.Error("Service stopped with an error", "error", err)
		return 1
	}

	slog.Info("Service exited gracefully")

	return 0
}

// Run starts a service and serves it until ctx is canceled.
//
//   - Blocks until the service has stopped and its resources are released.
//   - The cleanup of the service always runs once it started, and always after the server stopped:
//     after a graceful shutdown, and also when the server failed, for example because its port is
//     already in use.
//   - ctx: canceled when the process must stop (see signal.NotifyContext).
//
// It returns nil after a graceful shutdown, and an error if the service could not start or its
// server failed.
func Run(ctx context.Context, start StartFunc) error {
	app, err := start(ctx)
	if err != nil {
		return fmt.Errorf("failed to start: %w", err)
	}

	if app.Cleanup != nil {
		defer app.Cleanup()
	}

	return server.Run(ctx, app.Handler, app.Port)
}
