package httpapi_test

import (
	"encoding/json"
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

// router serves the API with an admin guard that lets the caller through, or not.
func router(t *testing.T, admin bool) *gin.Engine {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)

	engine, err := saga.NewEngine(service.Definition(time.Minute, 3))
	require.NoError(t, err)

	guard := func(c *gin.Context) {
		if !admin {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}

		c.Request = c.Request.WithContext(auth.WithClaims(c.Request.Context(), &auth.Claims{Roles: []string{auth.RoleAdmin}}))
		c.Next()
	}

	return httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(service.NewOnboardingService(pool, engine)),
		httpapi.Idempotent(pool), guard)
}

func send(router *gin.Engine, method, target, key, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")

	if key != "" {
		request.Header.Set(idempotency.KeyHeader, key)
	}

	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	return response
}

func start(t *testing.T, router *gin.Engine) string {
	t.Helper()

	created := send(router, http.MethodPost, "/onboardings", "start-1", `{"name":"Maria","email":"maria@example.com","cpf":"52998224725"}`)
	require.Equal(t, http.StatusAccepted, created.Code, created.Body.String())

	var body struct {
		OnboardingID string `json:"onboarding_id"`
	}
	require.NoError(t, json.Unmarshal(created.Body.Bytes(), &body))

	return body.OnboardingID
}

// An administrator resumes or cancels an onboarding; nobody else may.
func TestAdmin_ResumeAndCancel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		admin  bool
		action string
		body   string
		want   int
		status string
	}{
		{name: "resume", admin: true, action: "resume", want: http.StatusOK, status: "RUNNING"},
		{name: "cancel", admin: true, action: "cancel", body: `{"reason":"customer asked"}`, want: http.StatusOK, status: "FAILED"},
		{name: "not an administrator", admin: false, action: "cancel", body: `{}`, want: http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := router(t, tt.admin)
			id := start(t, r)

			response := send(r, http.MethodPost, "/admin/onboardings/"+id+"/"+tt.action, "op-1", tt.body)
			require.Equal(t, tt.want, response.Code, response.Body.String())

			if tt.status == "" {
				return
			}

			read := send(r, http.MethodGet, "/onboardings/"+id, "", "")
			assert.Contains(t, read.Body.String(), `"status":"`+tt.status+`"`)
		})
	}
}

func TestAdmin_ConflictsAndUnknownOnboardings(t *testing.T) {
	t.Parallel()

	r := router(t, true)
	id := start(t, r)

	require.Equal(t, http.StatusOK, send(r, http.MethodPost, "/admin/onboardings/"+id+"/cancel", "op-1", `{}`).Code)
	assert.Equal(t, http.StatusConflict, send(r, http.MethodPost, "/admin/onboardings/"+id+"/cancel", "op-2", `{}`).Code, "It ended already")
	assert.Equal(t, http.StatusConflict, send(r, http.MethodPost, "/admin/onboardings/"+id+"/resume", "op-3", "").Code)
	assert.Equal(t, http.StatusNotFound, send(r, http.MethodPost, "/admin/onboardings/0194f3b0-1a2b-7c3d-8e4f-5a6b7c8d9e01/resume", "op-4", "").Code)
}

// Every refusal has a code for a program and, when the client can fix it, says what to fix, without the
// value that was sent.
func TestAPI_Refusals(t *testing.T) {
	t.Parallel()

	r := router(t, true)
	id := start(t, r)
	unknown := "/onboardings/0194f3b0-1a2b-7c3d-8e4f-5a6b7c8d9e01"

	require.Equal(t, http.StatusOK, send(r, http.MethodPost, "/admin/onboardings/"+id+"/cancel", "op-1", `{}`).Code)

	tests := []struct {
		name        string
		method      string
		target      string
		body        string
		want        int
		wantCode    string
		wantMessage string
	}{
		{
			name: "missing fields", method: http.MethodPost, target: "/onboardings", body: `{"name":"MARKER"}`,
			want: http.StatusBadRequest, wantCode: "invalid_request", wantMessage: "Invalid request: email: required; cpf: required",
		},
		{
			name: "not a CPF", method: http.MethodPost, target: "/onboardings", body: `{"name":"MARKER","email":"marker@example.com","cpf":"MARKER"}`,
			want: http.StatusUnprocessableEntity, wantCode: "invalid_onboarding", wantMessage: "Invalid onboarding: cpf must have 11 digits",
		},
		{name: "unknown", method: http.MethodGet, target: unknown, want: http.StatusNotFound, wantCode: "onboarding_not_found", wantMessage: "Onboarding not found"},
		{
			name: "one that ended", method: http.MethodPost, target: "/admin/onboardings/" + id + "/cancel", body: `{}`,
			want: http.StatusConflict, wantCode: "invalid_state", wantMessage: "Not allowed in the state of the onboarding",
		},
		{
			name: "no Temporal", method: http.MethodPost, target: "/onboardings?engine=temporal",
			body: `{"name":"MARKER","email":"marker@example.com","cpf":"52998224725"}`,
			want: http.StatusUnprocessableEntity, wantCode: "invalid_onboarding", wantMessage: "Invalid onboarding: the temporal engine is not available",
		},
		{name: "unknown route", method: http.MethodGet, target: "/MARKER", want: http.StatusNotFound, wantCode: "route_not_found", wantMessage: "Route not found"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			response := send(r, tt.method, tt.target, "key-"+strings.ReplaceAll(tt.name, " ", "-"), tt.body)

			var body struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			}
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))

			assert.Equal(t, tt.want, response.Code)
			assert.Equal(t, tt.wantCode, body.Code)
			assert.Equal(t, tt.wantMessage, body.Message)
			assert.NotContains(t, response.Body.String(), "MARKER")
		})
	}
}

func TestRouter_LeavesTheAdminRoutesOutWithoutAGuard(t *testing.T) {
	t.Parallel()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	engine, err := saga.NewEngine(service.Definition(time.Minute, 3))
	require.NoError(t, err)

	r := httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(service.NewOnboardingService(pool, engine)),
		httpapi.Idempotent(pool), nil)

	assert.Equal(t, http.StatusNotFound, send(r, http.MethodPost, "/admin/onboardings/x/cancel", "k", `{}`).Code)
}
