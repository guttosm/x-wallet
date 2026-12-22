// Package httpapi holds the admin API of the wallet-service.
package httpapi

import (
	"context"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/aftercommit"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/dto"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/entity"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/service"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler serves the admin API.
type Handler struct {
	pool    *pgxpool.Pool
	wallets service.WalletService
}

// NewHandler creates a new instance of Handler.
func NewHandler(pool *pgxpool.Pool, wallets service.WalletService) *Handler {
	return &Handler{pool: pool, wallets: wallets}
}

// GetWallet handles GET /admin/wallets/{id}.
func (h *Handler) GetWallet(c *gin.Context) {
	h.run(c, "read", func(ctx context.Context, tx pgx.Tx) (*entity.Wallet, error) {
		return h.wallets.Get(ctx, tx, c.Param("id"))
	})
}

// BlockWallet handles POST /admin/wallets/{id}/block: the account of the wallet receives no money
// until it is unblocked, so a transfer to it is reversed.
func (h *Handler) BlockWallet(c *gin.Context) {
	var request dto.BlockWalletRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		middleware.Abort(c, http.StatusBadRequest, middleware.CodeInvalidRequest, "Invalid request", err)
		return
	}

	h.run(c, "block", func(ctx context.Context, tx pgx.Tx) (*entity.Wallet, error) {
		return h.wallets.Block(ctx, tx, c.Param("id"), request.Reason)
	})
}

// UnblockWallet handles POST /admin/wallets/{id}/unblock.
func (h *Handler) UnblockWallet(c *gin.Context) {
	h.run(c, "unblock", func(ctx context.Context, tx pgx.Tx) (*entity.Wallet, error) {
		return h.wallets.Unblock(ctx, tx, c.Param("id"))
	})
}

// run does the work of a request in a transaction and answers with the wallet. Blocking and
// unblocking are idempotent: the same request twice leaves the wallet as once.
func (h *Handler) run(c *gin.Context, operation string, work func(context.Context, pgx.Tx) (*entity.Wallet, error)) {
	ctx := c.Request.Context()

	tx, err := h.pool.Begin(ctx)
	if err != nil {
		h.fail(c, operation, err)
		return
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	// The relay is woken only once the change is committed
	hookCtx, runHooks := aftercommit.With(ctx)

	wallet, err := work(hookCtx, tx)
	if err == nil {
		err = tx.Commit(ctx)
	}

	if err != nil {
		h.fail(c, operation, err)
		return
	}

	runHooks(ctx)

	c.JSON(http.StatusOK, dto.WalletResponse{
		ID: wallet.ID, OnboardingID: wallet.OnboardingID, UserID: wallet.UserID, AccountID: wallet.AccountID,
		Currency: wallet.Currency, Status: string(wallet.Status), BlockReason: wallet.BlockReason,
		CreatedAt: wallet.CreatedAt, UpdatedAt: wallet.UpdatedAt,
	})
}

func (h *Handler) fail(c *gin.Context, operation string, err error) {
	switch {
	case errors.Is(err, service.ErrWalletNotFound):
		middleware.Abort(c, http.StatusNotFound, middleware.CodeWalletNotFound, "Wallet not found", nil)
	case errors.Is(err, entity.ErrInvalidChange):
		middleware.Abort(c, http.StatusUnprocessableEntity, middleware.CodeInvalidChange, "Invalid change",
			middleware.Explain(err, entity.ErrInvalidChange))
	default:
		middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to "+operation+" wallet", causeOf(err))
	}
}

// causeOf marks an error nobody expected as a failure of the database, the only dependency of the
// API. What is left is an event that could not be built, which is permanent: that is a bug.
func causeOf(err error) error {
	if retry.IsPermanent(err) {
		return err
	}

	return middleware.DependencyError(err)
}
