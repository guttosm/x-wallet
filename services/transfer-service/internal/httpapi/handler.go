package httpapi

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/dto"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
)

// errNotIdempotent is the cause of a request that reached its handler with no transaction to write in.
var errNotIdempotent = errors.New("the route is not behind the idempotency middleware")

// Handler serves the transfer API.
type Handler struct {
	// The business logic of transfers.
	transferService service.TransferService
	// Wakes the streams of GET /transfers/{id}/events; see WithUpdates.
	updates Updates
}

// NewHandler creates a new instance of Handler.
func NewHandler(s service.TransferService) *Handler {
	return &Handler{transferService: s}
}

// CreateTransfer handles POST /transfers.
//
//   - Validates the body: from, to, amount in cents and currency. A body that is not valid is
//     answered with 400, and a transfer that makes no sense, such as one to the same account, with
//     422.
//   - Must run behind the idempotency middleware, which gives it the transaction to write in and
//     remembers the response for the Idempotency-Key. Without it the request is answered with 500,
//     since nothing would stop a retry from moving the money twice.
//   - Answers 202 with the transfer id and a Location to follow it. The transfer is only accepted:
//     the fraud check, the debit and the credit happen afterwards, as events.
func (h *Handler) CreateTransfer(c *gin.Context) {
	var req dto.CreateTransferRequest

	if err := c.ShouldBindJSON(&req); err != nil {
		middleware.Abort(c, http.StatusBadRequest, middleware.CodeInvalidRequest, "Invalid request", err)
		return
	}

	// A customer moves money from their own account only
	if !auth.CanUseAccount(c.Request.Context(), req.From) {
		middleware.Abort(c, http.StatusForbidden, middleware.CodeAccountNotOwned, "You can only transfer from your own account", nil)
		return
	}

	ctx := c.Request.Context()

	tx, ok := idempotency.Tx(ctx)
	if !ok {
		middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to create transfer", errNotIdempotent)

		return
	}

	transfer, err := h.transferService.Request(ctx, tx, service.RequestTransfer{
		SourceAccountID:      req.From,
		DestinationAccountID: req.To,
		Amount:               req.Amount,
		Currency:             req.Currency,
	})
	if err != nil {
		if errors.Is(err, entity.ErrInvalidTransfer) {
			middleware.Abort(c, http.StatusUnprocessableEntity, middleware.CodeInvalidTransfer, "Invalid transfer",
				middleware.Explain(err, entity.ErrInvalidTransfer))

			return
		}

		// The details stay in the log: they come from the database
		middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to create transfer", middleware.DependencyError(err))

		return
	}

	c.Header("Location", "/transfers/"+transfer.ID)
	c.JSON(http.StatusAccepted, dto.CreateTransferResponse{
		TransferID: transfer.ID,
		Status:     string(transfer.Status),
	})
}

// GetTransfer handles GET /transfers/:id.
//
//   - Answers 200 with the current state of the transfer and the timeline of how it got there.
//   - Answers 404 if there is no transfer with the id, including an id that is not a UUID.
func (h *Handler) GetTransfer(c *gin.Context) {
	ctx := c.Request.Context()

	transfer, err := h.transferService.Get(ctx, c.Param("id"))
	if err != nil {
		if errors.Is(err, service.ErrTransferNotFound) {
			middleware.Abort(c, http.StatusNotFound, middleware.CodeTransferNotFound, "Transfer not found", nil)
			return
		}

		middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to get transfer", middleware.DependencyError(err))

		return
	}

	// A transfer the caller is not part of looks like one that does not exist
	if !auth.CanUseAccount(ctx, transfer.SourceAccountID) && !auth.CanUseAccount(ctx, transfer.DestinationAccountID) {
		middleware.Abort(c, http.StatusNotFound, middleware.CodeTransferNotFound, "Transfer not found", nil)
		return
	}

	c.JSON(http.StatusOK, toTransferResponse(transfer))
}

// toTransferResponse converts a transfer to its representation in the API.
func toTransferResponse(transfer *entity.Transfer) dto.TransferResponse {
	timeline := make([]dto.TransitionResponse, 0, len(transfer.Transitions))
	for _, transition := range transfer.Transitions {
		timeline = append(timeline, dto.TransitionResponse{
			From:   string(transition.From),
			To:     string(transition.To),
			Reason: transition.Reason,
			At:     transition.At,
		})
	}

	return dto.TransferResponse{
		ID:                transfer.ID,
		From:              transfer.SourceAccountID,
		To:                transfer.DestinationAccountID,
		Amount:            transfer.Amount,
		Currency:          transfer.Currency,
		Status:            string(transfer.Status),
		FailureReason:     transfer.FailureReason,
		ReviewRequestedAt: transfer.ReviewRequestedAt,
		CreatedAt:         transfer.CreatedAt,
		UpdatedAt:         transfer.UpdatedAt,
		Timeline:          timeline,
	}
}
