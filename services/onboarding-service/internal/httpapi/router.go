package httpapi

import (
	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Idempotent creates the idempotency middleware of the API.
//
//   - On the admin routes a key belongs to the operator who sent it: its scope is the subject of
//     their token, which the admin guard verified before.
//   - Signing up is public, so its keys share the empty scope, which no subject has. A caller who
//     repeats a key gets the stored answer only with the same body, byte for byte, and so with the
//     name, e-mail and CPF they would have to know already. With another body they get a 409, which
//     says that the key is in use and nothing else.
func Idempotent(pool *pgxpool.Pool) gin.HandlerFunc {
	return idempotency.Middleware(pool, idempotency.Config{Scope: auth.Subject})
}

// NewRouter sets up the routes of the onboarding-service.
//
//   - admin: lets only administrators through. Nil leaves the admin routes out.
func NewRouter(healthHandler *health.Handler, handler *Handler, idempotent, admin gin.HandlerFunc) *gin.Engine {
	router := gin.New()
	router.Use(
		// The span comes first, so it covers every other middleware and the logs carry its trace id
		middleware.Tracing("/healthz", "/readyz"),
		middleware.TraceID(),
		// Before the logger, so every log record of the request carries the correlation ID
		middleware.CorrelationID(),
		middleware.RequestLogger("/healthz", "/readyz"),
		middleware.Recovery(),
		middleware.ErrorHandler,
	)

	router.NoRoute(middleware.NoRoute)

	router.GET("/healthz", healthHandler.Live)
	router.GET("/readyz", healthHandler.Ready)

	router.POST("/onboardings", idempotent, handler.StartOnboarding)
	router.GET("/onboardings/:id", handler.GetOnboarding)

	if admin != nil {
		operators := router.Group("/admin/onboardings", admin)
		operators.POST("/:id/resume", idempotent, handler.ResumeOnboarding)
		operators.POST("/:id/cancel", idempotent, handler.CancelOnboarding)
	}

	return router
}
