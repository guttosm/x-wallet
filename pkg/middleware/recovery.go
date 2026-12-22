package middleware

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/logger"
)

// errPanic is the cause of a request that panicked. What it panicked with is in the line of the panic.
var errPanic = errors.New("the handler panicked, see the line Panic recovered")

// Recovery is a middleware that recovers from panics,
// logs the stack trace, and returns a standardized 500 error response.
//
// The value of a panic may be anything the handler had in hand, so the line only has its type, or its
// text as logger.Cause gives it when it is an error.
func Recovery() gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if r := recover(); r != nil {
				slog.ErrorContext(c.Request.Context(), "Panic recovered", "panic", panicText(r), "stack", string(debug.Stack()))

				Abort(c, http.StatusInternalServerError, CodeInternalError, "Internal server error", errPanic)
			}
		}()

		c.Next()
	}
}

// panicText tells what a handler panicked with, in words that are safe to log.
func panicText(value any) string {
	if err, ok := value.(error); ok {
		return logger.Cause(err)
	}

	return fmt.Sprintf("%T", value)
}
