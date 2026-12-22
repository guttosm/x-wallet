package middleware_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// payload is a request body with the rules the services use.
type payload struct {
	From   string `json:"from" binding:"required,max=8"`
	Amount int64  `json:"amount" binding:"required,gt=0"`
	Nested struct {
		Street string `json:"street"`
	} `json:"address"`
	Items []struct {
		Kind string `json:"kind" binding:"oneof=a b"`
	} `json:"items" binding:"dive"`
}

// bind answers 400 for a body that is not a payload, and 204 for one that is.
func bind(c *gin.Context) {
	var body payload
	if err := c.ShouldBindJSON(&body); err != nil {
		middleware.Abort(c, http.StatusBadRequest, middleware.CodeInvalidRequest, "Invalid request", err)
		return
	}

	c.Status(http.StatusNoContent)
}

func TestAbort_SaysWhatToFix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "two fields", body: `{}`, want: "Invalid request: from: required; amount: required"},
		{name: "a rule with a value", body: `{"from":"MARKERMARKER","amount":-7}`, want: "Invalid request: from: max; amount: gt"},
		{name: "a field of a list", body: `{"from":"a","amount":1,"items":[{"kind":"MARKER"}]}`, want: "Invalid request: kind: oneof"},
		{name: "wrong type", body: `{"from":"a","amount":"MARKER"}`, want: "Invalid request: amount: wrong type"},
		{name: "wrong type of a nested field", body: `{"address":{"street":77}}`, want: "Invalid request: address.street: wrong type"},
		{name: "a list instead of an object", body: `["MARKER"]`, want: "Invalid request: body: wrong type"},
		{name: "not JSON", body: `MARKER`, want: "Invalid request: body: not valid JSON"},
		{name: "cut short", body: `{"from":"MARKER`, want: "Invalid request: body: not valid JSON"},
		{name: "empty", body: ``, want: "Invalid request: body: required"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			router := gin.New()
			router.POST("/test", bind)

			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/test", strings.NewReader(tt.body)))

			var body map[string]any
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))

			assert.Equal(t, http.StatusBadRequest, response.Code)
			assert.Equal(t, "invalid_request", body["code"])
			assert.Equal(t, tt.want, body["message"])
			assert.Contains(t, body, "timestamp")
			assert.Len(t, body, 3)
		})
	}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestAbort_RequestLine(t *testing.T) {
	errDomain := errors.New("invalid transfer")

	tests := []struct {
		name        string
		status      int
		cause       error
		wantKind    string
		wantMessage string // error.message, and what the client is told
		wantCause   string // error.cause
	}{
		{name: "validation", status: 422, cause: middleware.Detail("amount: gt"), wantKind: "validation", wantMessage: "Refused: amount: gt"},
		{
			name: "error of the domain", status: 422, cause: middleware.Explain(fmt.Errorf("%w: same account", errDomain), errDomain),
			wantKind: "validation", wantMessage: "Refused: same account",
		},
		{name: "a cause that is not known to be clean", status: 400, cause: errors.New("bad MARKER"), wantKind: "validation", wantMessage: "Refused"},
		{name: "authentication", status: 401, wantKind: "authentication", wantMessage: "Refused"},
		{name: "authorization", status: 403, wantKind: "authorization", wantMessage: "Refused"},
		{name: "not found", status: 404, wantKind: "not_found", wantMessage: "Refused"},
		{name: "conflict", status: 409, wantKind: "conflict", wantMessage: "Refused"},
		{name: "rate limited", status: 429, wantKind: "rate_limited", wantMessage: "Refused"},
		{name: "unavailable", status: 503, cause: errors.New("dial"), wantKind: "dependency", wantMessage: "Refused", wantCause: "dial"},
		{name: "internal", status: 500, cause: errors.New("broken"), wantKind: "internal", wantMessage: "Refused", wantCause: "broken"},
		{
			name: "a dependency that says so", status: 500, cause: fmt.Errorf("get: %w", middleware.DependencyError(errors.New("no rows"))),
			wantKind: "dependency", wantMessage: "Refused", wantCause: "get: no rows",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buffer := captureLogs(t)

			router := gin.New()
			router.Use(middleware.RequestLogger())
			router.GET("/test", func(c *gin.Context) {
				middleware.Abort(c, tt.status, middleware.CodeInvalidRequest, "Refused", tt.cause)
			})

			response := performRequest(router)
			record := lastRecord(t, buffer)

			assert.Equal(t, tt.status, response.Code)
			assert.Contains(t, response.Body.String(), `"message":"`+tt.wantMessage+`"`)
			assert.Equal(t, fmt.Sprintf("GET /test %d invalid_request", tt.status), record["msg"])
			assert.Equal(t, "invalid_request", record["error.code"])
			assert.Equal(t, tt.wantKind, record["error.kind"])
			assert.Equal(t, tt.wantMessage, record["error.message"])
			assert.NotContains(t, buffer.String(), "MARKER")

			if tt.wantCause == "" {
				assert.NotContains(t, record, "error.cause")
			} else {
				assert.Equal(t, tt.wantCause, record["error.cause"])
				assert.NotContains(t, response.Body.String(), tt.wantCause)
			}
		})
	}

	assert.NoError(t, middleware.DependencyError(nil))
}
