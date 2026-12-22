// Package health provides the liveness and readiness endpoints shared by every service.
package health

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/middleware"
)

// readinessTimeout is how long the readiness endpoint waits for the dependencies to answer.
const readinessTimeout = 2 * time.Second

// Pinger is implemented by any dependency able to report its own availability
// (e.g. *pgxpool.Pool or *kafka.Publisher).
type Pinger interface {
	Ping(ctx context.Context) error
}

// Dependency is something the service needs in order to take traffic.
type Dependency struct {
	// How the dependency is called in logs and error responses (e.g. "database").
	Name string
	// The check that tells whether the dependency is reachable.
	Pinger Pinger
}

// Handler exposes the liveness and readiness endpoints of a service.
type Handler struct {
	// What the service depends on to be considered ready.
	dependencies []Dependency
}

// NewHandler creates a new instance of Handler.
func NewHandler(dependencies ...Dependency) *Handler {
	return &Handler{dependencies: dependencies}
}

// Live reports that the process is up. It never touches external dependencies.
func (h *Handler) Live(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// Ready reports whether the service can take traffic.
//
//   - Pings every dependency at the same time, with a 2 second timeout.
//   - Responds 200 when all of them answer and 503 naming the ones that did not.
func (h *Handler) Ready(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), readinessTimeout)
	defer cancel()

	start := time.Now()
	errs, durations := make([]error, len(h.dependencies)), make([]time.Duration, len(h.dependencies))

	var wg sync.WaitGroup
	for i, dependency := range h.dependencies {
		wg.Go(func() {
			errs[i] = dependency.Pinger.Ping(ctx)
			durations[i] = time.Since(start)
		})
	}
	wg.Wait()

	var unavailable []string
	for i, err := range errs {
		if err != nil {
			name := h.dependencies[i].Name
			logger.DependencyFailure(ctx, logger.DependencyCall{
				Name: name, Operation: "ping", Duration: durations[i], Err: err,
			})

			unavailable = append(unavailable, name)
		}
	}

	if len(unavailable) > 0 {
		message := "Dependencies unavailable: " + strings.Join(unavailable, ", ")
		middleware.Abort(c, http.StatusServiceUnavailable, middleware.CodeNotReady, message, nil)
		return
	}

	c.JSON(http.StatusOK, gin.H{"status": "ready"})
}
