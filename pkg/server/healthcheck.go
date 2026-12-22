package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"
)

const (
	// HealthcheckArg is the argument that makes a service check itself instead of starting.
	HealthcheckArg = "healthcheck"

	defaultPort        = "8080"
	healthcheckTimeout = 3 * time.Second
)

// HealthcheckRequested reports whether the program was started to check a running instance.
//
// The images have no shell and no wget, so the container healthcheck runs the service binary itself
// with the argument "healthcheck", e.g. ./service healthcheck.
//
// It returns true if the first argument after the program name is "healthcheck".
func HealthcheckRequested(args []string) bool {
	return len(args) > 1 && args[1] == HealthcheckArg
}

// Healthcheck asks the service listening on this machine if it is ready.
//
//   - Calls GET /readyz on the loopback interface, so it also fails when the database or the broker
//     are unreachable. The request is cut after three seconds.
//   - port: the port the service listens on. Empty means 8080.
//
// The error says why it is not ready.
func Healthcheck(port string) (int, error) {
	if port == "" {
		port = defaultPort
	}

	ctx, cancel := context.WithTimeout(context.Background(), healthcheckTimeout)
	defer cancel()

	url := "http://" + net.JoinHostPort("127.0.0.1", port) + "/readyz"

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 1, err
	}

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 1, err
	}
	defer func() { _ = response.Body.Close() }()

	if response.StatusCode != http.StatusOK {
		return 1, fmt.Errorf("%s answered %s", url, response.Status)
	}

	return 0, nil
}
