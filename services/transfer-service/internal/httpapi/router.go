// Package httpapi holds the HTTP handlers and router of the transfer-service.
package httpapi

import (
	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Idempotent creates the idempotency middleware of the API. A key belongs to the caller who sent it:
// its scope is the subject of their token, so two customers can use the same key, and neither gets
// the response of the other. The guards run first, or there is no subject to read.
func Idempotent(pool *pgxpool.Pool) gin.HandlerFunc {
	return idempotency.Middleware(pool, idempotency.Config{Scope: auth.Subject})
}

// NewRouter sets up the HTTP routes for the application.
//
//   - idempotent: the idempotency middleware, which POST /transfers must go through.
//   - guards: run before every route of the API, such as the authentication. None leaves
//     the API open.
func NewRouter(healthHandler *health.Handler, handler *Handler, idempotent gin.HandlerFunc, guards ...gin.HandlerFunc) *gin.Engine {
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

	// Transfers
	// The guards come before the idempotency middleware: an unauthenticated request uses no key, and
	// a key is kept under the subject the guard verified
	api := router.Group("/transfers", guards...)
	api.POST("", idempotent, handler.CreateTransfer)
	api.GET("/:id", handler.GetTransfer)
	api.GET("/:id/events", handler.StreamTransfer)

	return router
}
