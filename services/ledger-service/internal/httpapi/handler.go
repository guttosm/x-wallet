package httpapi

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/dto"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
)

// Handler serves the account API: the balance and the statement of an account.
type Handler struct {
	// The read side of the ledger.
	accountService service.AccountQueryService
}

// NewHandler creates a new instance of Handler.
func NewHandler(s service.AccountQueryService) *Handler {
	return &Handler{accountService: s}
}

// GetBalance handles GET /accounts/:id/balance.
//
//   - Answers 200 with the balance of the account in minor units, derived from its postings at the
//     moment of the request.
//   - Answers 404 if there is no account with the id.
func (h *Handler) GetBalance(c *gin.Context) {
	ctx := c.Request.Context()

	balance, err := h.accountService.Balance(ctx, c.Param("id"))
	if err != nil {
		if errors.Is(err, service.ErrAccountNotFound) {
			middleware.Abort(c, http.StatusNotFound, middleware.CodeAccountNotFound, "Account not found", nil)
			return
		}

		// The details stay in the log: they come from the database
		middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to get balance", middleware.DependencyError(err))

		return
	}

	c.JSON(http.StatusOK, dto.BalanceResponse{
		AccountID: balance.AccountID,
		Currency:  balance.Currency,
		Balance:   balance.Balance,
	})
}

// GetStatement handles GET /accounts/:id/statement.
//
//   - Answers 200 with one page of the postings of the account, newest first, and the cursor of the
//     next page unless this is the last.
//   - Reads the size of the page from limit, 1 to 100 and 20 when absent, and where it starts from
//     cursor, which is the next_cursor of the page before.
//   - Answers 400 for a limit out of range or a cursor this API did not hand out, before anything
//     is read.
//   - Answers 404 if there is no account with the id. An account with no postings is a 200 with an
//     empty list.
func (h *Handler) GetStatement(c *gin.Context) {
	limit, err := statementLimit(c.Query("limit"))
	if err != nil {
		middleware.Abort(c, http.StatusBadRequest, middleware.CodeInvalidRequest, "Invalid request", middleware.Detail(err.Error()))
		return
	}

	// No cursor is the first page, which the service knows as zero
	var after int64

	if cursor := c.Query("cursor"); cursor != "" {
		if after, err = decodeCursor(cursor); err != nil {
			middleware.Abort(c, http.StatusBadRequest, middleware.CodeInvalidCursor, "Invalid request", middleware.Detail(err.Error()))
			return
		}
	}

	ctx := c.Request.Context()

	page, err := h.accountService.Statement(ctx, c.Param("id"), after, limit)
	if err != nil {
		switch {
		case errors.Is(err, service.ErrAccountNotFound):
			middleware.Abort(c, http.StatusNotFound, middleware.CodeAccountNotFound, "Account not found", nil)
		case errors.Is(err, service.ErrInvalidStatementQuery):
			middleware.Abort(c, http.StatusBadRequest, middleware.CodeInvalidRequest, "Invalid request",
				middleware.Explain(err, service.ErrInvalidStatementQuery))
		default:
			middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to get statement",
				middleware.DependencyError(err))
		}

		return
	}

	c.JSON(http.StatusOK, toStatementResponse(page))
}

// statementLimit reads the size of a page from the limit of the query.
//
// It fails if the limit is not an integer from 1 to service.MaxStatementLimit.
func statementLimit(raw string) (int, error) {
	if raw == "" {
		return service.DefaultStatementLimit, nil
	}

	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 1 || limit > service.MaxStatementLimit {
		return 0, fmt.Errorf("limit must be an integer from 1 to %d", service.MaxStatementLimit)
	}

	return limit, nil
}

// toStatementResponse converts a page of the statement to its representation in the API.
func toStatementResponse(page *entity.StatementPage) dto.StatementResponse {
	// Never nil, so an account with no postings is an empty list in the JSON, not null
	items := make([]dto.StatementItemResponse, 0, len(page.Lines))
	for _, line := range page.Lines {
		items = append(items, dto.StatementItemResponse{
			EntryID:     line.EntryID,
			Side:        string(line.Side),
			Amount:      line.Amount,
			Currency:    line.Currency,
			Description: line.Description,
			SagaID:      line.SagaID,
			Step:        line.Step,
			CreatedAt:   line.CreatedAt.UTC(),
		})
	}

	response := dto.StatementResponse{Items: items}
	if page.Next != 0 {
		response.NextCursor = encodeCursor(page.Next)
	}

	return response
}
