package middleware_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An unknown route has the error body every other refusal has, also with the error handler in place.
func TestNoRoute(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		method string
		target string
	}{
		{name: "unknown path", method: http.MethodGet, target: "/MARKER"},
		{name: "unknown method of a known path", method: http.MethodDelete, target: "/test"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			router := gin.New()
			router.Use(middleware.Recovery(), middleware.ErrorHandler)
			router.NoRoute(middleware.NoRoute)
			router.GET("/test", func(c *gin.Context) { c.Status(http.StatusNoContent) })

			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(tt.method, tt.target, nil))

			var body map[string]any
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body), response.Body.String())

			assert.Equal(t, http.StatusNotFound, response.Code)
			assert.Equal(t, "route_not_found", body["code"])
			assert.Equal(t, "Route not found", body["message"])
			assert.Contains(t, body, "timestamp")
			assert.NotContains(t, response.Body.String(), "MARKER")
		})
	}
}
