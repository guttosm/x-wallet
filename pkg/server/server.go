// Package server runs an HTTP server and shuts it down gracefully.
package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"
)

const (
	// readHeaderTimeout is how long a client may take to send the headers of a request.
	readHeaderTimeout = 10 * time.Second

	// shutdownTimeout is how long the requests in flight are given to end when the server stops.
	shutdownTimeout = 10 * time.Second
)

// Run serves HTTP requests until ctx is cancelled, and then shuts the server down gracefully.
//
//   - Blocks until the server has stopped, so what comes after it in the caller is the cleanup.
//   - A port that cannot be listened on, for example one already in use, is returned as an error
//     right away. The process is never ended from here: the caller releases what it holds and
//     decides the exit code.
//   - When ctx is cancelled no new connection is accepted, and the requests in flight have ten
//     seconds to end.
//   - ctx: cancelled when the process must stop (see signal.NotifyContext).
//
// It returns nil after a graceful shutdown, and an error if the server could not listen, stopped on
// its own, or had to cut requests short.
func Run(ctx context.Context, router http.Handler, port string) error {
	srv := newServer(router, port)

	// Listening does not wait for anything, so it does not follow ctx: a signal that came during
	// the startup still gets the graceful shutdown below.
	listener, err := new(net.ListenConfig).Listen(context.WithoutCancel(ctx), "tcp", srv.Addr)
	if err != nil {
		return fmt.Errorf("failed to listen on port %s: %w", port, err)
	}

	stopped := make(chan error, 1)

	go func() { stopped <- srv.Serve(listener) }()

	slog.InfoContext(ctx, "Server running", "port", port)

	select {
	case err := <-stopped:
		// Serve only returns on its own when it can no longer accept connections
		return fmt.Errorf("server stopped: %w", err)
	case <-ctx.Done():
	}

	slog.InfoContext(ctx, "Shutting down server...")

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("server forced to shutdown: %w", err)
	}

	return nil
}

// newServer builds the HTTP server of a service.
func newServer(router http.Handler, port string) *http.Server {
	return &http.Server{
		Addr:              ":" + port,
		Handler:           router,
		ReadHeaderTimeout: readHeaderTimeout,
	}
}
