// Package middleware provides the Gin middlewares shared by every service.
package middleware

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
)

// internalErrorMessage is all a client is told about an error that no handler answered.
const internalErrorMessage = "An error occurred"

// ErrorHandler is a middleware that answers for the handlers that registered an error in the Gin
// context instead of answering.
//
//   - If nothing was written yet, responds with an HTTP 500 status code and a standardized
//     `ErrorResponse` in JSON format.
//   - The response never carries the errors: they may come from the database or another dependency,
//     and say more than a client should know. They are the error.cause of the request line, also when
//     the handler had already answered.
func ErrorHandler(c *gin.Context) {
	c.Next()

	if len(c.Errors) == 0 {
		return
	}

	causes := make([]error, 0, len(c.Errors))
	for _, err := range c.Errors {
		causes = append(causes, err.Err)
	}

	cause := errors.Join(causes...)

	if !c.Writer.Written() {
		Abort(c, http.StatusInternalServerError, CodeInternalError, internalErrorMessage, cause)
		return
	}

	// The answer is on its way. What failed after it is the service's to explain, unless the answer
	// already refused the request: then the error may quote it
	status := c.Writer.Status()
	if status >= http.StatusBadRequest && status < http.StatusInternalServerError {
		return
	}

	if request := requestOf(c); request != nil {
		if request.failure.kind == "" {
			request.failure.kind = kindInternal
		}

		request.failure.cause = errors.Join(request.failure.cause, cause)
	}
}
