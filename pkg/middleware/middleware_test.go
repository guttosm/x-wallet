package middleware_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/stretchr/testify/assert"
)

func performRequest(router *gin.Engine) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w
}

func TestErrorHandler(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		handler        gin.HandlerFunc
		expectedStatus int
		// expectedBody is what the body must contain. The body must be empty when there is none.
		expectedBody []string
		// unexpectedBody is what the body must never contain.
		unexpectedBody []string
	}{
		{
			// What went wrong inside the service is not for the client to read
			name:           "with error",
			handler:        func(c *gin.Context) { _ = c.Error(errors.New("boom: pq: relation \"transfers\" does not exist")) },
			expectedStatus: http.StatusInternalServerError,
			expectedBody:   []string{`"message":"An error occurred"`},
			unexpectedBody: []string{"boom", "relation", `"error"`},
		},
		{
			name: "with several errors",
			handler: func(c *gin.Context) {
				_ = c.Error(errors.New("first failure"))
				_ = c.Error(errors.New("second failure"))
			},
			expectedStatus: http.StatusInternalServerError,
			expectedBody:   []string{`"message":"An error occurred"`},
			unexpectedBody: []string{"first failure", "second failure", `"error"`},
		},
		{
			// A handler that answered keeps its answer, and its error stays out of it
			name: "with error after the handler answered",
			handler: func(c *gin.Context) {
				c.JSON(http.StatusBadGateway, gin.H{"message": "upstream failed"})
				_ = c.Error(errors.New("dial tcp 10.0.0.7:5432: connection refused"))
			},
			expectedStatus: http.StatusBadGateway,
			expectedBody:   []string{"upstream failed"},
			unexpectedBody: []string{"10.0.0.7", "connection refused"},
		},
		{
			name:           "without error",
			handler:        func(c *gin.Context) { c.Status(http.StatusNoContent) },
			expectedStatus: http.StatusNoContent,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			router := gin.New()
			router.Use(middleware.ErrorHandler)
			router.GET("/test", tt.handler)

			w := performRequest(router)

			assert.Equal(t, tt.expectedStatus, w.Code)
			if len(tt.expectedBody) == 0 {
				assert.Empty(t, w.Body.String())
			}
			for _, expected := range tt.expectedBody {
				assert.Contains(t, w.Body.String(), expected)
			}
			for _, unexpected := range tt.unexpectedBody {
				assert.NotContains(t, w.Body.String(), unexpected)
			}
		})
	}
}

func TestRecovery_RecoversFromPanic(t *testing.T) {
	t.Parallel()

	router := gin.New()
	router.Use(middleware.Recovery())
	router.GET("/test", func(_ *gin.Context) {
		panic("something went wrong")
	})

	w := performRequest(router)

	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Contains(t, w.Body.String(), "Internal server error")
	assert.NotContains(t, w.Body.String(), "something went wrong")
}
