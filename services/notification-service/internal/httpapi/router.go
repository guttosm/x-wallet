// Package httpapi holds the probes of the notification-service, which has no API of its own: it
// e-mails the customers about their onboarding and their transfers.
package httpapi

import (
	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/middleware"
)

// NewRouter sets up the probes.
func NewRouter(healthHandler *health.Handler) *gin.Engine {
	router := gin.New()
	router.Use(middleware.CorrelationID(), middleware.Recovery(), middleware.ErrorHandler)

	router.NoRoute(middleware.NoRoute)

	router.GET("/healthz", healthHandler.Live)
	router.GET("/readyz", healthHandler.Ready)

	return router
}
