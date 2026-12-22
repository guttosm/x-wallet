package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/services/notification-service/internal/httpapi"
	"github.com/stretchr/testify/assert"
)

// The mode of gin belongs to the whole process, so it is set once, before the parallel tests start.
func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	m.Run()
}

func TestRouter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		target   string
		want     int
		wantBody string
	}{
		{name: "liveness", target: "/healthz", want: http.StatusOK, wantBody: "ok"},
		{name: "readiness", target: "/readyz", want: http.StatusOK, wantBody: "ready"},
		{name: "unknown route", target: "/does-not-exist", want: http.StatusNotFound, wantBody: `"code":"route_not_found"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			response := httptest.NewRecorder()
			httpapi.NewRouter(health.NewHandler()).ServeHTTP(response, httptest.NewRequest(http.MethodGet, tt.target, nil))

			assert.Equal(t, tt.want, response.Code)
			assert.Contains(t, response.Body.String(), tt.wantBody)
		})
	}
}
