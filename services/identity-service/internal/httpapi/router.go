// Package httpapi holds the probes of the identity-service, which has no API of its own: it answers
// the commands of the onboarding saga.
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
