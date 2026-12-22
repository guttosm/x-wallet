package httpapi_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/httpapi"
	"github.com/stretchr/testify/assert"
)

// --- Mock for the dependencies checked by the readiness probe ---

type mockPinger struct {
	err error
}

func (m *mockPinger) Ping(_ context.Context) error {
	return m.err
}

// newRouter builds the router with a service that has nothing to say, since these tests are about the probes.
func newRouter(database, broker error) *gin.Engine {
	return httpapi.NewRouter(
		health.NewHandler(
			health.Dependency{Name: "database", Pinger: &mockPinger{err: database}},
			health.Dependency{Name: "broker", Pinger: &mockPinger{err: broker}},
		),
		httpapi.NewHandler(&mockTransferService{}),
		func(c *gin.Context) { c.Next() },
	)
}

// --- Tests ---

func TestRouter_Probes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		database       error
		broker         error
		target         string
		expectedStatus int
		expectedBody   string
	}{
		{name: "health route", target: "/healthz", expectedStatus: http.StatusOK, expectedBody: "ok"},
		{name: "ready route", target: "/readyz", expectedStatus: http.StatusOK, expectedBody: "ready"},
		{
			name: "ready route with the database down", database: errors.New("connection refused"), target: "/readyz",
			expectedStatus: http.StatusServiceUnavailable, expectedBody: "Dependencies unavailable: database",
		},
		{
			name: "ready route with the broker down", broker: errors.New("no brokers reachable"), target: "/readyz",
			expectedStatus: http.StatusServiceUnavailable, expectedBody: "Dependencies unavailable: broker",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			router := newRouter(tt.database, tt.broker)

			req := httptest.NewRequest(http.MethodGet, tt.target, nil)
			w := httptest.NewRecorder()

			router.ServeHTTP(w, req)

			assert.Equal(t, tt.expectedStatus, w.Code)
			assert.Contains(t, w.Body.String(), tt.expectedBody)
		})
	}
}

func TestRouter_CorrelationID(t *testing.T) {
	t.Parallel()

	router := newRouter(nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set(middleware.CorrelationIDHeader, "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17")
	w := httptest.NewRecorder()

	router.ServeHTTP(w, req)

	assert.Equal(t, "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17", w.Header().Get(middleware.CorrelationIDHeader))
}

func TestRouter_UnknownRoute(t *testing.T) {
	t.Parallel()

	router := newRouter(nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/does-not-exist", nil)
	w := httptest.NewRecorder()

	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, w.Body.String(), `"code":"route_not_found"`)
}
