package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/service"
	"github.com/guttosm/x-wallet/services/onboarding-service/migrations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const signUpBody = `{"name":"Maria","email":"maria@example.com","cpf":"52998224725"}`

// operatorsRouter serves the API with an admin guard that takes the bearer token as the subject of an
// administrator.
func operatorsRouter(t *testing.T) *gin.Engine {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)

	engine, err := saga.NewEngine(service.Definition(time.Minute, 3))
	require.NoError(t, err)

	guard := func(c *gin.Context) {
		subject, found := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
		if !found {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}

		c.Request = c.Request.WithContext(auth.WithClaims(c.Request.Context(),
			&auth.Claims{Subject: subject, Roles: []string{auth.RoleAdmin}}))
		c.Next()
	}

	return httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(service.NewOnboardingService(pool, engine)),
		httpapi.Idempotent(pool), guard)
}

// sendAs sends a request with the token given, or with none.
func sendAs(router *gin.Engine, subject, target, key, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(idempotency.KeyHeader, key)

	if subject != "" {
		request.Header.Set("Authorization", "Bearer "+subject)
	}

	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	return response
}

func isReplay(response *httptest.ResponseRecorder) bool {
	return response.Header().Get(idempotency.ReplayedHeader) == "true"
}

// Signing up is public, so everybody shares the keys. What a caller who reuses one can learn is
// limited: the stored answer needs the same data, and other data only says that the key is in use.
func TestStartOnboarding_ReusedKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// A token on a public route is not verified, so it must not count
		subject    string
		body       string
		want       int
		wantReplay bool
	}{
		{name: "the same data", body: signUpBody, want: http.StatusAccepted, wantReplay: true},
		{name: "the same data, with a token nobody verified", subject: "ops-1", body: signUpBody, want: http.StatusAccepted, wantReplay: true},
		{name: "other data", body: strings.Replace(signUpBody, "52998224725", "11144477735", 1), want: http.StatusConflict},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := operatorsRouter(t)
			id := start(t, r)

			response := sendAs(r, tt.subject, "/onboardings", "start-1", tt.body)

			assert.Equal(t, tt.want, response.Code, response.Body.String())
			assert.Equal(t, tt.wantReplay, isReplay(response))
			assert.Equal(t, tt.wantReplay, strings.Contains(response.Body.String(), id))
		})
	}
}

// On the admin routes a key belongs to the operator who sent it, and is apart from the public ones.
func TestAdmin_KeysBelongToTheOperator(t *testing.T) {
	t.Parallel()

	r := operatorsRouter(t)
	resume := "/admin/onboardings/" + start(t, r) + "/resume"

	first := sendAs(r, "ops-1", resume, "op-1", "")
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())
	assert.False(t, isReplay(first))

	assert.True(t, isReplay(sendAs(r, "ops-1", resume, "op-1", "")), "The same operator")

	other := sendAs(r, "ops-2", resume, "op-1", "")
	assert.Equal(t, http.StatusOK, other.Code)
	assert.False(t, isReplay(other), "Another operator resumes it themselves")

	assert.Equal(t, http.StatusUnauthorized, sendAs(r, "", resume, "op-1", "").Code, "Refused before the key is looked at")
	assert.Equal(t, http.StatusAccepted, sendAs(r, "", "/onboardings", "op-1", signUpBody).Code,
		"The key of an operator is free for a sign-up")
}
