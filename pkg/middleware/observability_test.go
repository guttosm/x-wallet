package middleware_test

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/stretchr/testify/assert"
)

// captureLogs replaces the default logger by one that writes to a buffer for the duration of the test.
//
// The default logger belongs to the process, so a test that captures it cannot run in parallel. It
// runs alone: the parallel tests only start once every test like it has ended.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	var buffer bytes.Buffer
	slog.SetDefault(logger.New(&buffer, "test-service"))

	return &buffer
}

// correlationID is an ID a client sends.
const correlationID = "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17"

func TestCorrelationID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		header string
		reused bool
	}{
		{name: "reuses the UUID sent by the client", header: correlationID, reused: true},
		{name: "in upper case too", header: strings.ToUpper(correlationID), reused: true},
		{name: "generates one when the header is missing"},
		{name: "replaces a text", header: "maria@example.com"},
		{name: "replaces a UUID with something after it", header: correlationID + " maria"},
		{name: "replaces a UUID in braces", header: "{" + correlationID + "}"},
		{name: "replaces a UUID without hyphens", header: strings.ReplaceAll(correlationID, "-", "")},
		{name: "replaces a text of the same length", header: strings.Repeat("z", len(correlationID))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var fromContext string
			router := gin.New()
			router.Use(middleware.CorrelationID())
			router.GET("/test", func(c *gin.Context) {
				fromContext = logger.CorrelationID(c.Request.Context())
				c.Status(http.StatusNoContent)
			})

			req := httptest.NewRequest(http.MethodGet, "/test", nil)
			if tt.header != "" {
				req.Header.Set(middleware.CorrelationIDHeader, tt.header)
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)

			assert.NoError(t, uuid.Validate(fromContext))
			assert.Equal(t, tt.reused, fromContext == tt.header)
			assert.Equal(t, fromContext, w.Header().Get(middleware.CorrelationIDHeader))
		})
	}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestRequestLogger_SkipsPaths(t *testing.T) {
	buffer := captureLogs(t)

	router := gin.New()
	router.Use(middleware.RequestLogger("/test"))
	router.GET("/test", func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	w := performRequest(router)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Empty(t, buffer.String())
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestRecovery_LogsWithTheRequestContext(t *testing.T) {
	buffer := captureLogs(t)

	router := gin.New()
	router.Use(middleware.CorrelationID(), middleware.Recovery())
	router.GET("/test", func(_ *gin.Context) {
		panic("something went wrong")
	})

	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req.Header.Set(middleware.CorrelationIDHeader, correlationID)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Contains(t, buffer.String(), `"msg":"Panic recovered"`)
	assert.Contains(t, buffer.String(), `"correlation_id":"`+correlationID+`"`)
}

// What a handler panics with may be a value of the request: the line has its type, and an error
// without what it quotes.
//
//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestRecovery_LogsWhatIsSafeOfThePanic(t *testing.T) {
	type request struct{ Name string }

	tests := []struct {
		name  string
		value any
		want  string
	}{
		{name: "a text", value: "MARKER", want: "string"},
		{name: "a struct", value: request{Name: "MARKER"}, want: "middleware_test.request"},
		{name: "an error", value: errors.New("no such MARKER@example.com"), want: "no such [REDACTED]"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buffer := captureLogs(t)

			router := gin.New()
			router.Use(middleware.Recovery())
			router.GET("/test", func(*gin.Context) { panic(tt.value) })
			performRequest(router)

			record := lastRecord(t, buffer)
			assert.Equal(t, tt.want, record["panic"])
			assert.Contains(t, record["stack"], "observability_test.go", "The stack leads to the handler")
			assert.NotContains(t, buffer.String(), "MARKER")
		})
	}
}
