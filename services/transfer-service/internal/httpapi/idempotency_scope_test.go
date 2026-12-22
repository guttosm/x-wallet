package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sharedKey is the Idempotency-Key every request of these tests carries, with the same body.
const sharedKey = "key-1"

// sendBehind sends the transfer of validBody under sharedKey through a router with the guard given.
func sendBehind(a *api, guard gin.HandlerFunc) *httptest.ResponseRecorder {
	a.t.Helper()

	transfers := service.NewTransferService(postgres.NewTransferRepository(a.pool))
	router := httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(transfers), httpapi.Idempotent(a.pool), guard)

	request := httptest.NewRequest(http.MethodPost, "/transfers", strings.NewReader(validBody))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(idempotency.KeyHeader, sharedKey)

	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	return response
}

func customerOf(subject, account string) *auth.Claims {
	return &auth.Claims{Subject: subject, Roles: []string{auth.RoleCustomer}, AccountID: account}
}

// A key belongs to the caller who sent it: with the key and the body of alice, nobody else gets her
// response, and she still gets hers.
func TestAPI_KeysBelongToTheCaller(t *testing.T) {
	t.Parallel()

	alice := customerOf("alice", "acc-source")

	tests := []struct {
		name          string
		guard         gin.HandlerFunc
		want          int
		wantReplayed  bool
		wantTransfers int
	}{
		{name: "the same customer", guard: as(alice), want: http.StatusAccepted, wantReplayed: true, wantTransfers: 1},
		// Two logins on one account, so both may send the same body
		{name: "another customer of the account", guard: as(customerOf("bruno", "acc-source")), want: http.StatusAccepted, wantTransfers: 2},
		{name: "a customer of another account", guard: as(customerOf("carol", "acc-other")), want: http.StatusForbidden, wantTransfers: 1},
		// Refused before the key is looked at. The verifier is not reached without a token
		{name: "a caller without a token", guard: auth.Guard(nil), want: http.StatusUnauthorized, wantTransfers: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			a := newAPI(t)

			first := sendBehind(a, as(alice))
			require.Equal(t, http.StatusAccepted, first.Code, first.Body.String())
			id := transferIDOf(t, first)

			second := sendBehind(a, tt.guard)

			assert.Equal(t, tt.want, second.Code, second.Body.String())
			assert.Equal(t, tt.wantReplayed, second.Header().Get(idempotency.ReplayedHeader) == "true")
			assert.Equal(t, tt.wantReplayed, strings.Contains(second.Body.String(), id), "Only its owner sees the transfer")
			assert.Equal(t, tt.wantReplayed, strings.Contains(second.Header().Get("Location"), id))
			assert.Equal(t, tt.wantTransfers, a.count("transfers"))

			again := sendBehind(a, as(alice))
			assert.Equal(t, first.Body.String(), again.Body.String(), "The first customer still gets their own response")
		})
	}
}

// Keys used to be stored with an empty scope, whoever sent them. No caller has an empty subject, so
// such a row answers nobody, its owner included, and blocks nobody. It goes when it expires.
func TestAPI_KeysWithoutAScopeAnswerNobody(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		caller *auth.Claims
		want   int
	}{
		{name: "the customer who sent it", caller: customerOf("alice", "acc-source"), want: http.StatusAccepted},
		{name: "a customer of another account", caller: customerOf("carol", "acc-other"), want: http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			a := newAPI(t)

			// Without a guard there is no subject, as for every request before
			old := a.do(http.MethodPost, "/transfers", sharedKey, validBody)
			require.Equal(t, http.StatusAccepted, old.Code, old.Body.String())

			response := sendBehind(a, as(tt.caller))

			assert.Equal(t, tt.want, response.Code, response.Body.String())
			assert.Empty(t, response.Header().Get(idempotency.ReplayedHeader))
			assert.NotContains(t, response.Body.String(), transferIDOf(t, old))
		})
	}
}
