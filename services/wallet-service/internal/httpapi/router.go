package httpapi

import (
	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/middleware"
)

// NewRouter sets up the routes of the wallet-service.
//
//   - admin: lets only administrators through. Nil leaves the admin routes out.
func NewRouter(healthHandler *health.Handler, handler *Handler, admin gin.HandlerFunc) *gin.Engine {
	router := gin.New()
	router.Use(
		middleware.Tracing("/healthz", "/readyz"),
		middleware.TraceID(),
		middleware.CorrelationID(),
		middleware.RequestLogger("/healthz", "/readyz"),
		middleware.Recovery(),
		middleware.ErrorHandler,
	)

	router.NoRoute(middleware.NoRoute)

	router.GET("/healthz", healthHandler.Live)
	router.GET("/readyz", healthHandler.Ready)

	if admin != nil {
		wallets := router.Group("/admin/wallets", admin)
		wallets.GET("/:id", handler.GetWallet)
		wallets.POST("/:id/block", handler.BlockWallet)
		wallets.POST("/:id/unblock", handler.UnblockWallet)
	}

	return router
}
