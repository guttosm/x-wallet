package httpapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/entity"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/logtest"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/service"
	"github.com/guttosm/x-wallet/services/wallet-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var logs *logtest.Recorder

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	logs = logtest.Install()

	m.Run()
}

// failingService cannot read a wallet.
type failingService struct {
	service.WalletService

	err error
}

func (s failingService) Get(context.Context, pgx.Tx, string) (*entity.Wallet, error) {
	return nil, s.err
}

// get asks for a wallet, under a correlation id of its own, and returns the answer and its line.
func get(t *testing.T, router *gin.Engine, target string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()

	id := uuid.NewString()
	request := httptest.NewRequest(http.MethodGet, target, nil)
	request.Header.Set("X-Correlation-ID", id)

	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	lines := logs.With("correlation_id", id)
	require.Len(t, lines, 1)

	return response, lines[0]
}

// The line tells a failure of the database from a bug of the service, and the client neither.
func TestGetWallet_TellsWhatFailed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		closed   bool
		err      error
		wantKind string
	}{
		{name: "no connection", closed: true, wantKind: "dependency"},
		{name: "a query that failed", err: errors.New("failed to read wallet: connection reset"), wantKind: "dependency"},
		{name: "an event that cannot be built", err: retry.Permanent(errors.New("no such type")), wantKind: "internal"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
			if tt.closed {
				pool.Close()
			}

			router := httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(pool, failingService{err: tt.err}),
				func(c *gin.Context) { c.Next() })

			response, line := get(t, router, "/admin/wallets/"+uuid.NewString())

			assert.Equal(t, http.StatusInternalServerError, response.Code)
			assert.Equal(t, "ERROR", line["level"])
			assert.Equal(t, "internal_error", line["error.code"])
			assert.Equal(t, tt.wantKind, line["error.kind"])
			assert.NotEmpty(t, line["error.cause"])

			var body map[string]any
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
			assert.Equal(t, "Failed to read wallet", body["message"])
		})
	}
}

// Without an administrator there are no admin routes, so they are unknown too.
func TestRouter_UnknownRoute(t *testing.T) {
	t.Parallel()

	router := httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(nil, nil), nil)
	response, line := get(t, router, "/admin/wallets/w-1")

	assert.Equal(t, http.StatusNotFound, response.Code)
	assert.Contains(t, response.Body.String(), `"code":"route_not_found"`)
	assert.Equal(t, "GET unmatched 404 route_not_found", line["msg"])
}
