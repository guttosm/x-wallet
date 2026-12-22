package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/service"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// failingService fails everything it is asked.
type failingService struct {
	service.OnboardingService

	err error
}

func (s failingService) Start(context.Context, pgx.Tx, service.StartOnboarding) (*service.Onboarding, error) {
	return nil, s.err
}

func (s failingService) Get(context.Context, string) (*service.Onboarding, error) {
	return nil, s.err
}

func (s failingService) Resume(context.Context, pgx.Tx, string) (*service.Onboarding, error) {
	return nil, s.err
}

// The line tells a failure of the database from one of the service, on every route.
//
//nolint:paralleltest // captures the default logger of the process
func TestAPI_TellsWhatFailed(t *testing.T) {
	const valid = `{"name":"Maria","email":"maria@example.com","cpf":"52998224725"}`

	database := errors.New("failed to read saga: connection reset")

	tests := []struct {
		name     string
		method   string
		target   string
		body     string
		err      error
		wantKind string
	}{
		{name: "start, the database", method: http.MethodPost, target: "/onboardings", body: valid, err: database, wantKind: "dependency"},
		{name: "get, the database", method: http.MethodGet, target: "/onboardings/1", err: database, wantKind: "dependency"},
		{name: "resume, the database", method: http.MethodPost, target: "/admin/onboardings/1/resume", err: database, wantKind: "dependency"},
		{
			name: "start, a command that cannot be built", method: http.MethodPost, target: "/onboardings", body: valid,
			err: retry.Permanent(errors.New("no such type")), wantKind: "internal",
		},
		{
			name: "resume, an onboarding that changed", method: http.MethodPost, target: "/admin/onboardings/1/resume",
			err: fmt.Errorf("%w: read at version 2", saga.ErrConcurrentUpdate), wantKind: "internal",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previous := slog.Default()
			t.Cleanup(func() { slog.SetDefault(previous) })

			var logs bytes.Buffer
			slog.SetDefault(logger.New(&logs, "test-service"))

			inTx := func(c *gin.Context) {
				c.Request = c.Request.WithContext(idempotency.WithTx(c.Request.Context(), struct{ pgx.Tx }{}))
				c.Next()
			}
			router := httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(failingService{err: tt.err}),
				inTx, func(c *gin.Context) { c.Next() })

			response := send(router, tt.method, tt.target, "", tt.body)

			var line map[string]any
			require.NoError(t, json.Unmarshal(logs.Bytes(), &line), logs.String())

			assert.Equal(t, http.StatusInternalServerError, response.Code)
			assert.Equal(t, "internal_error", line["error.code"])
			assert.Equal(t, tt.wantKind, line["error.kind"])
			assert.Equal(t, tt.err.Error(), line["error.cause"])
		})
	}
}
