package middleware

import (
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/logger"
)

// unmatchedRoute is the route of a request that no route of the router serves.
const unmatchedRoute = "unmatched"

// RequestLogger is a middleware that writes one line per HTTP request, once it is handled: the only
// one, also for a request that failed. Its message is "POST /transfers 422 invalid_transfer".
//
//   - http.route is the pattern of the route, and never the path, which holds account ids.
//   - Tells the shape of what was sent, and never a value: the size of the body the handler read, its
//     content type, and the names of its fields and of the query parameters. The body is followed as
//     the handler reads it: nothing is read ahead, and nothing of it is kept.
//   - usr.id and client.id come from the authentication, through SetUser.
//   - error.code, error.kind, error.message and error.cause come from Abort, or from ErrorHandler for
//     an error no handler answered.
//   - Logs with the request context, so the record carries trace_id and correlation_id.
//   - Uses the error level for 5xx responses, warn for 4xx and info for the rest.
//   - skipPaths: the paths that get no line, such as the probes.
//
// A stream has its line when it ends. The response is not touched.
func RequestLogger(skipPaths ...string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if slices.Contains(skipPaths, c.Request.URL.Path) {
			c.Next()
			return
		}

		start := time.Now()
		request := &requestRecord{}
		c.Set(requestKey{}, request)

		if body := c.Request.Body; body != nil && body != http.NoBody {
			request.body = &bodyShape{ReadCloser: body}
			c.Request.Body = request.body
		}

		// A handler may replace the request, but not what the client sent
		query, content := c.Request.URL.RawQuery, c.GetHeader("Content-Type")

		c.Next()

		request.log(c, time.Since(start), query, content)
	}
}

// log writes the line of a request.
func (r *requestRecord) log(c *gin.Context, duration time.Duration, query, content string) {
	ctx, status := c.Request.Context(), c.Writer.Status()

	// Refused by something that did not say why, such as the router for an unknown route
	if r.failure.kind == "" && status >= http.StatusBadRequest {
		r.failure.kind = kindOf(status, nil)
	}

	level := slog.LevelInfo
	switch {
	case status >= http.StatusInternalServerError, r.failure.cause != nil:
		level = slog.LevelError
	case status >= http.StatusBadRequest:
		level = slog.LevelWarn
	}

	log := slog.Default()
	if !log.Enabled(ctx, level) {
		return
	}

	method, route := methodOf(c.Request.Method), c.FullPath()
	if route == "" {
		route = unmatchedRoute
	}

	message := method + " " + route + " " + strconv.Itoa(status)
	if r.failure.code != "" {
		message += " " + string(r.failure.code)
	}

	attrs := make([]slog.Attr, 0, 14)
	attrs = append(attrs,
		slog.String(logger.HTTPMethodKey, method),
		slog.String(logger.HTTPRouteKey, route),
		slog.Int(logger.HTTPStatusCodeKey, status),
		slog.Duration(logger.DurationKey, duration),
	)

	attrs = appendText(attrs, logger.ErrorCodeKey, string(r.failure.code))
	attrs = appendText(attrs, logger.ErrorKindKey, r.failure.kind)
	attrs = appendText(attrs, logger.ErrorMessageKey, r.failure.message)
	attrs = appendText(attrs, logger.ErrorCauseKey, r.failure.causeText())
	attrs = appendText(attrs, logger.HTTPRequestContentTypeKey, contentType(content))

	if r.body != nil {
		attrs = append(attrs, slog.Int64(logger.HTTPRequestBodyBytesKey, r.body.bytes))
		attrs = appendNames(attrs, logger.HTTPRequestFieldsKey, r.body.scanner.names)
	}

	attrs = appendNames(attrs, logger.HTTPRequestQueryKeysKey, queryKeys(query))
	attrs = appendText(attrs, logger.UserIDKey, r.userID)
	attrs = appendText(attrs, logger.ClientIDKey, r.clientID)

	log.LogAttrs(ctx, level, message, attrs...)
}

// appendText adds a field, unless it is empty.
func appendText(attrs []slog.Attr, key, value string) []slog.Attr {
	if value == "" {
		return attrs
	}

	return append(attrs, slog.String(key, value))
}

// appendNames adds a list of names, unless it is empty.
func appendNames(attrs []slog.Attr, key string, names []string) []slog.Attr {
	if len(names) == 0 {
		return attrs
	}

	return append(attrs, slog.Any(key, names))
}

// methodOf returns the method of a request. The client writes it, so one that HTTP does not define is
// "_OTHER", as the OpenTelemetry conventions name it.
func methodOf(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return method
	}

	return "_OTHER"
}
