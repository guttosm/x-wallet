package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
)

// The pace of a stream.
const (
	// heartbeat keeps the connection open through proxies that close idle ones.
	heartbeat = 15 * time.Second

	// recheck reads the transfer even without a notification, should one be lost.
	recheck = 5 * time.Second

	// streamLimit ends a stream that has followed a transfer this long; the client reconnects.
	streamLimit = 10 * time.Minute
)

// Updates wakes a stream when a transfer may have changed. live.Hub implements it.
type Updates interface {
	Subscribe(transferID string) (<-chan struct{}, func())
}

// WithUpdates makes the streams of the handler wake on the changes of transfers. Without it a
// stream reads the transfer every recheck.
func (h *Handler) WithUpdates(updates Updates) *Handler {
	h.updates = updates
	return h
}

// StreamTransfer handles GET /transfers/{id}/events, a stream of Server-Sent Events.
//
//   - The same access as GET /transfers/{id}: 404 for a transfer that does not exist or the caller
//     is not part of.
//   - Sends the transfer at once, as an event "transfer" whose id is its version, then again each
//     time it changes; the data is the body of GET /transfers/{id}.
//   - Ends after sending a final state (COMPLETED, REJECTED, REVERSED), and after streamLimit.
//   - A comment every heartbeat keeps proxies from closing the connection.
func (h *Handler) StreamTransfer(c *gin.Context) {
	ctx := c.Request.Context()
	id := c.Param("id")

	// Subscribed before the first read, so a change between the read and the subscription is not missed
	changes, unsubscribe := h.subscribe(id)
	defer unsubscribe()

	transfer, err := h.transferService.Get(ctx, id)
	if err != nil {
		if errors.Is(err, service.ErrTransferNotFound) {
			middleware.Abort(c, http.StatusNotFound, middleware.CodeTransferNotFound, "Transfer not found", nil)
			return
		}

		middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to get transfer", middleware.DependencyError(err))

		return
	}

	if !auth.CanUseAccount(ctx, transfer.SourceAccountID) && !auth.CanUseAccount(ctx, transfer.DestinationAccountID) {
		middleware.Abort(c, http.StatusNotFound, middleware.CodeTransferNotFound, "Transfer not found", nil)
		return
	}

	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Header("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)

	sent := -1

	send := func(transfer *entity.Transfer) bool {
		if transfer.Version == sent {
			return true
		}

		data, err := json.Marshal(toTransferResponse(transfer))
		if err != nil {
			return false
		}

		if _, err := fmt.Fprintf(c.Writer, "event: transfer\nid: %d\ndata: %s\n\n", transfer.Version, data); err != nil {
			return false
		}

		c.Writer.Flush()
		sent = transfer.Version

		return true
	}

	if !send(transfer) || transfer.Status.IsFinal() {
		return
	}

	beat, again, limit := time.NewTicker(heartbeat), time.NewTicker(recheck), time.NewTimer(streamLimit)
	defer beat.Stop()
	defer again.Stop()
	defer limit.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-limit.C:
			return
		case <-beat.C:
			if _, err := fmt.Fprint(c.Writer, ": keep-alive\n\n"); err != nil {
				return
			}

			c.Writer.Flush()

			continue
		case _, open := <-changes:
			if !open {
				return
			}
		case <-again.C:
		}

		start := time.Now()

		current, err := h.transferService.Get(ctx, id)
		if err != nil {
			// The client left while the transfer was being read: nothing failed
			if ctx.Err() != nil {
				return
			}

			// The stream goes on, so the request line does not tell this failure
			logger.DependencyFailure(ctx, logger.DependencyCall{
				Name: "database", Operation: "find_transfer", Duration: time.Since(start), Err: err,
			}, slog.String(logger.TransferIDKey, transfer.ID))

			continue
		}

		if !send(current) || current.Status.IsFinal() {
			return
		}
	}
}

// subscribe follows a transfer, if the handler has updates; otherwise the stream only rechecks.
func (h *Handler) subscribe(id string) (<-chan struct{}, func()) {
	if h.updates == nil {
		return nil, func() {}
	}

	return h.updates.Subscribe(id)
}
