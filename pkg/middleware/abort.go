package middleware

import (
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/logger"
)

// The kinds of error of the request line: whose problem it is.
const (
	kindValidation     = "validation"
	kindAuthentication = "authentication"
	kindAuthorization  = "authorization"
	kindNotFound       = "not_found"
	kindConflict       = "conflict"
	kindRateLimited    = "rate_limited"
	kindDependency     = "dependency"
	kindInternal       = "internal"
)

// Abort ends the request with a standardized error response, and records why for the request line.
//
//		middleware.Abort(c, http.StatusNotFound, middleware.CodeTransferNotFound, "Transfer not found", nil)
//		middleware.Abort(c, http.StatusBadRequest, middleware.CodeInvalidRequest, "Invalid request", err)
//		middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed to get transfer", err)
//
//	  - Do not log the error as well: the request line has the code, the kind and the cause.
//	  - code: one of the codes of this package.
//	  - message: a fixed text, with no value of the request. The client reads it, and it is the
//	    error.message of the line.
//	  - cause: the error behind the answer, or nil. Pass it always: what is told depends on the status.
//	    Below 500 the client can fix it, so what is known to be clean is added to the message, as in
//	    "Invalid request: from: required; amount: gt": the errors of binding a body, and the ones made
//	    with Detail or Explain. Any other cause is dropped, since it may quote the request. From 500 on
//	    the cause only goes to the log, as error.cause.
//
// The error.kind of the line comes from the status. A cause wrapped with DependencyError makes it
// "dependency".
func Abort(c *gin.Context, status int, code Code, message string, cause error) {
	failure := requestError{code: code, kind: kindOf(status, cause)}

	if status >= http.StatusInternalServerError {
		failure.cause = cause
	} else if summary := summaryOf(cause); summary != "" {
		message += ": " + summary
	}

	failure.message = message

	if request := requestOf(c); request != nil {
		request.failure = failure
	}

	c.AbortWithStatusJSON(status, NewErrorResponse(code, message))
}

// detailError is a cause the client may read.
type detailError struct{ text string }

func (e *detailError) Error() string { return e.text }

// Detail makes a cause for Abort that is safe to tell the client and to log.
//
//   - text: what is wrong, as "limit: must be an integer from 1 to 100". It names the field and the
//     rule, and never the value that was sent.
func Detail(text string) error {
	return &detailError{text: text}
}

// Explain makes a cause for Abort, like Detail, from an error of the domain:
//
//	middleware.Explain(err, entity.ErrInvalidTransfer)
//
// gives "amount must be greater than zero" for "invalid transfer: amount must be greater than zero".
//
//   - kind: the error that err wraps, whose own text is left out, since the message says it already.
//
// Use it only for an error whose every text was written for the client, with no value of the request.
func Explain(err, kind error) error {
	return Detail(strings.TrimLeft(strings.TrimPrefix(err.Error(), kind.Error()), ": \n"))
}

// dependencyError marks a cause that is the failure of a dependency.
type dependencyError struct{ error }

func (e *dependencyError) Unwrap() error { return e.error }

// DependencyError marks the cause of a 500 as the failure of a dependency, such as the database, so
// the error.kind of the request line is "dependency" and not "internal".
//
// It returns nil for a nil error.
func DependencyError(err error) error {
	if err == nil {
		return nil
	}

	return &dependencyError{err}
}

// SetUser names the caller in the request line, as usr.id and client.id.
//
//   - userID: the subject of the token. Never a username or an e-mail.
//   - clientID: the client the token was issued to.
//
// The authentication calls it, so a handler does not.
func SetUser(c *gin.Context, userID, clientID string) {
	if request := requestOf(c); request != nil {
		request.userID, request.clientID = userID, clientID
	}
}

// requestError is why a request failed, for the request line.
type requestError struct {
	code    Code
	kind    string
	message string
	cause   error
}

// requestRecord is what the request line tells besides what gin knows.
type requestRecord struct {
	failure  requestError
	userID   string
	clientID string
	body     *bodyShape
}

// requestKey is the key of the requestRecord in the gin context.
type requestKey struct{}

// requestOf returns the record of a request, or nil when it has no request line, such as a probe.
func requestOf(c *gin.Context) *requestRecord {
	value, _ := c.Get(requestKey{})
	request, _ := value.(*requestRecord)

	return request
}

// kindOf tells whose problem an error is.
func kindOf(status int, cause error) string {
	var dependency *dependencyError
	if errors.As(cause, &dependency) {
		return kindDependency
	}

	switch status {
	case http.StatusUnauthorized:
		return kindAuthentication
	case http.StatusForbidden:
		return kindAuthorization
	case http.StatusNotFound:
		return kindNotFound
	case http.StatusConflict:
		return kindConflict
	case http.StatusTooManyRequests:
		return kindRateLimited
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return kindDependency
	}

	if status >= http.StatusInternalServerError {
		return kindInternal
	}

	return kindValidation
}

// causeText is the error.cause of a failure, or an empty text.
func (e *requestError) causeText() string {
	return logger.Cause(e.cause)
}
