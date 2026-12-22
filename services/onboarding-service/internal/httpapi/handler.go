// Package httpapi holds the API of the onboarding-service.
package httpapi

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/dto"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/service"
	"github.com/jackc/pgx/v5"
)

// errNotIdempotent is the cause of a request that reached its handler with no transaction to write in.
var errNotIdempotent = errors.New("the route is not behind the idempotency middleware")

// Handler serves the onboarding API.
type Handler struct {
	onboardings service.OnboardingService
}

// NewHandler creates a new instance of Handler.
func NewHandler(s service.OnboardingService) *Handler {
	return &Handler{onboardings: s}
}

// StartOnboarding handles POST /onboardings.
//
//   - Runs behind the idempotency middleware, which requires the Idempotency-Key and gives the
//     transaction: the saga, its first command and the stored response commit together.
//   - Answers 202 with the onboarding_id and a Location; the saga runs behind the request.
//   - 400 for a body that cannot be read, 422 for data that is not valid.
func (h *Handler) StartOnboarding(c *gin.Context) {
	var request dto.StartOnboardingRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		middleware.Abort(c, http.StatusBadRequest, middleware.CodeInvalidRequest, "Invalid request", err)
		return
	}

	ctx := c.Request.Context()

	tx, ok := idempotency.Tx(ctx)
	if !ok {
		middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to start onboarding", errNotIdempotent)

		return
	}

	onboarding, err := h.onboardings.Start(ctx, tx, service.StartOnboarding{
		Name: request.Name, Email: request.Email, CPF: request.CPF,
		// ?engine=temporal runs the onboarding as a Temporal workflow
		Engine: c.Query("engine"),
	})
	if err != nil {
		if errors.Is(err, service.ErrInvalidOnboarding) {
			middleware.Abort(c, http.StatusUnprocessableEntity, middleware.CodeInvalidOnboarding, "Invalid onboarding",
				middleware.Explain(err, service.ErrInvalidOnboarding))

			return
		}

		middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to start onboarding", causeOf(err))

		return
	}

	c.Header("Location", "/onboardings/"+onboarding.Saga.ID)
	c.JSON(http.StatusAccepted, dto.StartOnboardingResponse{
		OnboardingID: onboarding.Saga.ID, Status: string(onboarding.Saga.Status), Engine: onboarding.Engine,
	})
}

// GetOnboarding handles GET /onboardings/{id}: the state, the current step and the history.
func (h *Handler) GetOnboarding(c *gin.Context) {
	ctx := c.Request.Context()

	onboarding, err := h.onboardings.Get(ctx, c.Param("id"))
	if err != nil {
		h.fail(c, "get", err)
		return
	}

	c.JSON(http.StatusOK, toResponse(onboarding))
}

// ResumeOnboarding handles POST /admin/onboardings/{id}/resume: sends again what the
// onboarding waits for. 409 for an onboarding that ended.
func (h *Handler) ResumeOnboarding(c *gin.Context) {
	h.operate(c, func(tx pgx.Tx) (*service.Onboarding, error) {
		return h.onboardings.Resume(c.Request.Context(), tx, c.Param("id"))
	})
}

// CancelOnboarding handles POST /admin/onboardings/{id}/cancel: undoes a running
// onboarding. 409 for one that is not running.
func (h *Handler) CancelOnboarding(c *gin.Context) {
	var request dto.CancelOnboardingRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		middleware.Abort(c, http.StatusBadRequest, middleware.CodeInvalidRequest, "Invalid request", err)
		return
	}

	h.operate(c, func(tx pgx.Tx) (*service.Onboarding, error) {
		return h.onboardings.Cancel(c.Request.Context(), tx, c.Param("id"), request.Reason)
	})
}

// operate runs an operation of an operator in the transaction of the idempotency middleware.
func (h *Handler) operate(c *gin.Context, operation func(pgx.Tx) (*service.Onboarding, error)) {
	tx, ok := idempotency.Tx(c.Request.Context())
	if !ok {
		middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to change onboarding", errNotIdempotent)
		return
	}

	onboarding, err := operation(tx)
	if err != nil {
		h.fail(c, "change", err)
		return
	}

	c.JSON(http.StatusOK, toResponse(onboarding))
}

// fail answers an error of the service.
func (h *Handler) fail(c *gin.Context, operation string, err error) {
	switch {
	case errors.Is(err, service.ErrOnboardingNotFound):
		middleware.Abort(c, http.StatusNotFound, middleware.CodeOnboardingNotFound, "Onboarding not found", nil)
	case errors.Is(err, service.ErrNotAllowed):
		middleware.Abort(c, http.StatusConflict, middleware.CodeInvalidState, "Not allowed in the state of the onboarding", nil)
	case errors.Is(err, service.ErrEngineUnavailable):
		middleware.Abort(c, http.StatusServiceUnavailable, middleware.CodeEngineUnavailable, "Onboarding engine unavailable", err)
	default:
		middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to "+operation+" onboarding", causeOf(err))
	}
}

// causeOf marks an error nobody expected as a failure of the database, where every onboarding is
// registered. Two are not: a command or an event that could not be built, which is permanent, and an
// onboarding that changed meanwhile.
func causeOf(err error) error {
	if retry.IsPermanent(err) || errors.Is(err, saga.ErrConcurrentUpdate) {
		return err
	}

	return middleware.DependencyError(err)
}

// toResponse maps an onboarding to the API.
func toResponse(onboarding *service.Onboarding) dto.OnboardingResponse {
	instance := onboarding.Saga

	history := make([]dto.HistoryEntryResponse, 0, len(onboarding.History))
	for _, entry := range onboarding.History {
		history = append(history, dto.HistoryEntryResponse{Step: entry.Step, Action: entry.Action, Detail: entry.Detail, At: entry.At})
	}

	return dto.OnboardingResponse{
		OnboardingID:  instance.ID,
		Engine:        onboarding.Engine,
		Status:        string(instance.Status),
		CurrentStep:   onboarding.Step,
		FailedStep:    instance.FailedStep,
		FailureReason: instance.FailureReason,
		UserID:        instance.Data["user_id"],
		WalletID:      instance.Data["wallet_id"],
		AccountID:     instance.Data["account_id"],
		CreatedAt:     instance.CreatedAt,
		UpdatedAt:     instance.UpdatedAt,
		History:       history,
	}
}
