package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/httpapi"
	"github.com/stretchr/testify/assert"
)

// A customer reads only their own account; one they may not read looks like it does not exist.
func TestRouter_CustomersReadTheirOwnAccount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		caller    *auth.Claims
		path      string
		want      int
		wantCalls int
	}{
		{name: "the owner", caller: &auth.Claims{Roles: []string{auth.RoleCustomer}, AccountID: "acc-001"}, path: "/accounts/acc-001/balance", want: http.StatusOK, wantCalls: 1},
		{name: "another customer", caller: &auth.Claims{Roles: []string{auth.RoleCustomer}, AccountID: "acc-002"}, path: "/accounts/acc-001/balance", want: http.StatusNotFound},
		{name: "another customer, the statement", caller: &auth.Claims{Roles: []string{auth.RoleCustomer}, AccountID: "acc-002"}, path: "/accounts/acc-001/statement", want: http.StatusNotFound},
		{name: "an admin", caller: &auth.Claims{Roles: []string{auth.RoleAdmin}}, path: "/accounts/acc-001/balance", want: http.StatusOK, wantCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := &mockAccountQueryService{balance: &entity.AccountBalance{AccountID: "acc-001", Currency: "BRL"}}
			router := httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(svc), func(c *gin.Context) {
				c.Request = c.Request.WithContext(auth.WithClaims(c.Request.Context(), tt.caller))
				c.Next()
			})

			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, tt.path, nil))

			assert.Equal(t, tt.want, response.Code)
			assert.Equal(t, tt.wantCalls, svc.calls, "An account the caller may not read is not even looked up")
		})
	}
}
