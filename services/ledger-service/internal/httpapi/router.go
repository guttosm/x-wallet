// Package httpapi holds the HTTP handlers and router of the ledger-service.
package httpapi

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/middleware"
)

// NewRouter sets up the HTTP routes for the application.
func NewRouter(healthHandler *health.Handler, handler *Handler, guards ...gin.HandlerFunc) *gin.Engine {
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

	// Accounts: the guards authenticate the caller, and a customer sees only their own account
	accounts := router.Group("/accounts/:id", append(guards, ownAccount)...)
	accounts.GET("/balance", handler.GetBalance)
	accounts.GET("/statement", handler.GetStatement)

	return router
}

// ownAccount lets a customer read only their own account, and an administrator any. An account
// the caller may not read looks like one that does not exist. Without authentication it lets
// everyone through.
func ownAccount(c *gin.Context) {
	if !auth.CanUseAccount(c.Request.Context(), c.Param("id")) {
		middleware.Abort(c, http.StatusNotFound, middleware.CodeAccountNotFound, "Account not found", nil)
		return
	}

	c.Next()
}
