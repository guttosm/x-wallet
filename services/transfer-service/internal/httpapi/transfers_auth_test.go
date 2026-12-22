package httpapi_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/guttosm/x-wallet/services/transfer-service/migrations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// as is a guard that authenticates every request as the caller given, as auth.Guard does with a token.
func as(claims *auth.Claims) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Request = c.Request.WithContext(auth.WithClaims(c.Request.Context(), claims))
		c.Next()
	}
}

// A customer moves money from their own account only, and reads only the transfers they are part of.
func TestAPI_CustomersActOnTheirOwnAccount(t *testing.T) {
	t.Parallel()

	alice := &auth.Claims{Subject: "alice", Roles: []string{auth.RoleCustomer}, AccountID: "acc-source"}
	carol := &auth.Claims{Subject: "carol", Roles: []string{auth.RoleCustomer}, AccountID: "acc-other"}
	ops := &auth.Claims{Subject: "ops", Roles: []string{auth.RoleAdmin}}

	tests := []struct {
		name       string
		caller     *auth.Claims
		wantCreate int
		wantRead   int
	}{
		{name: "the owner of the source", caller: alice, wantCreate: http.StatusAccepted, wantRead: http.StatusOK},
		{name: "a customer of another account", caller: carol, wantCreate: http.StatusForbidden, wantRead: http.StatusNotFound},
		{name: "a customer without a wallet yet", caller: &auth.Claims{Subject: "new", Roles: []string{auth.RoleCustomer}}, wantCreate: http.StatusForbidden, wantRead: http.StatusNotFound},
		{name: "an admin", caller: ops, wantCreate: http.StatusAccepted, wantRead: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
			transfers := service.NewTransferService(postgres.NewTransferRepository(pool))
			handler := httpapi.NewHandler(transfers)
			idempotent := httpapi.Idempotent(pool)

			do := func(caller *auth.Claims, method, target, body string) *httptest.ResponseRecorder {
				router := httpapi.NewRouter(health.NewHandler(), handler, idempotent, as(caller))

				request := httptest.NewRequest(method, target, strings.NewReader(body))
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set(idempotency.KeyHeader, "key-"+caller.Subject)

				response := httptest.NewRecorder()
				router.ServeHTTP(response, request)

				return response
			}

			created := do(tt.caller, http.MethodPost, "/transfers", validBody)
			assert.Equal(t, tt.wantCreate, created.Code, created.Body.String())

			// A transfer of the owner of the source, read by the caller of the case. When the caller
			// is the owner, this is a replay of the request above, with the same answer
			own := do(alice, http.MethodPost, "/transfers", validBody)
			require.Equal(t, http.StatusAccepted, own.Code)

			read := do(tt.caller, http.MethodGet, own.Header().Get("Location"), "")
			assert.Equal(t, tt.wantRead, read.Code)

			// The stream of the transfer answers as reading it does. The transfer stays
			// REQUESTED, so a stream that is open is ended by the client going away
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()

			stream := httptest.NewRequestWithContext(ctx, http.MethodGet, own.Header().Get("Location")+"/events", nil)
			streamed := httptest.NewRecorder()
			httpapi.NewRouter(health.NewHandler(), handler, idempotent, as(tt.caller)).ServeHTTP(streamed, stream)
			assert.Equal(t, tt.wantRead, streamed.Code)
			assert.Equal(t, tt.wantRead == http.StatusOK, strings.Contains(streamed.Body.String(), "event: transfer"),
				"Only a caller who may read the transfer gets it")
		})
	}
}
