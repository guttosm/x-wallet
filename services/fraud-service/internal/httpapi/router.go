// Package httpapi holds the HTTP handlers and router of the fraud-service.
package httpapi

import (
	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/middleware"
)

// NewRouter sets up the HTTP routes for the application.
func NewRouter(healthHandler *health.Handler) *gin.Engine {
	router := gin.New()
	router.Use(
		// The span comes first, so it covers every other middleware and the logs carry its trace id
		middleware.Tracing("/healthz", "/readyz"),
		middleware.TraceID(),
		// Before the logger, so every log record of the request carries the correlation ID
		middleware.CorrelationID(),
		// Probes are polled every few seconds, so keep them out of the access log
		middleware.RequestLogger("/healthz", "/readyz"),
		middleware.Recovery(),
		middleware.ErrorHandler,
	)

	router.NoRoute(middleware.NoRoute)

	// Probes
	router.GET("/healthz", healthHandler.Live)
	router.GET("/readyz", healthHandler.Ready)

	return router
}
