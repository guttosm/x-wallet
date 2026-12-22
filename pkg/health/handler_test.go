package health_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/stretchr/testify/assert"
)

type mockPinger struct {
	err error
}

func (m *mockPinger) Ping(_ context.Context) error {
	return m.err
}

func newRouter(database, broker health.Pinger) *gin.Engine {
	handler := health.NewHandler(
		health.Dependency{Name: "database", Pinger: database},
		health.Dependency{Name: "broker", Pinger: broker},
	)

	router := gin.New()
	router.GET("/healthz", handler.Live)
	router.GET("/readyz", handler.Ready)
	return router
}

func TestLive(t *testing.T) {
	t.Parallel()

	router := newRouter(&mockPinger{err: errors.New("db down")}, &mockPinger{err: errors.New("broker down")})

	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	assert.Equal(t, http.StatusOK, w.Code)
	assert.JSONEq(t, `{"status":"ok"}`, w.Body.String())
}

func TestReady(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		database        error
		broker          error
		expectedStatus  int
		expectedBody    []string
		notExpectedBody []string
	}{
		{
			name:           "every dependency available",
			expectedStatus: http.StatusOK,
			expectedBody:   []string{`"status":"ready"`},
		},
		{
			name:            "database unavailable",
			database:        errors.New("connection refused"),
			expectedStatus:  http.StatusServiceUnavailable,
			expectedBody:    []string{"Dependencies unavailable: database"},
			notExpectedBody: []string{"broker", "connection refused"},
		},
		{
			name:            "broker unavailable",
			broker:          errors.New("no brokers reachable"),
			expectedStatus:  http.StatusServiceUnavailable,
			expectedBody:    []string{"Dependencies unavailable: broker"},
			notExpectedBody: []string{"database", "no brokers reachable"},
		},
		{
			name:           "both unavailable",
			database:       errors.New("connection refused"),
			broker:         errors.New("no brokers reachable"),
			expectedStatus: http.StatusServiceUnavailable,
			expectedBody:   []string{"Dependencies unavailable: database, broker"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			router := newRouter(&mockPinger{err: tt.database}, &mockPinger{err: tt.broker})

			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))

			assert.Equal(t, tt.expectedStatus, w.Code)
			for _, expected := range tt.expectedBody {
				assert.Contains(t, w.Body.String(), expected)
			}
			for _, notExpected := range tt.notExpectedBody {
				assert.NotContains(t, w.Body.String(), notExpected)
			}
		})
	}
}

func TestReady_WithoutDependencies(t *testing.T) {
	t.Parallel()

	router := gin.New()
	router.GET("/readyz", health.NewHandler().Ready)

	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	assert.Equal(t, http.StatusOK, w.Code)
}
