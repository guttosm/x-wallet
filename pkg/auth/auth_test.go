package auth_test

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const issuer = "http://localhost:8180/realms/wallet"

var signingKey, otherKey = mustKey(), mustKey()

func mustKey() *rsa.PrivateKey {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}

	return key
}

func verifier() *auth.Verifier {
	return auth.NewVerifierWithKeys(issuer, func(*jwt.Token) (any, error) { return &signingKey.PublicKey, nil })
}

// token signs a Keycloak-like access token, changed by the case.
func token(t *testing.T, change func(jwt.MapClaims), key any, method jwt.SigningMethod) string {
	t.Helper()

	claims := jwt.MapClaims{
		"iss": issuer, "sub": "user-1", "azp": "wallet-app", "preferred_username": "alice",
		"exp": time.Now().Add(5 * time.Minute).Unix(), "iat": time.Now().Unix(),
		"account_id": "acc-001", "realm_access": map[string]any{"roles": []string{"customer"}},
	}
	if change != nil {
		change(claims)
	}

	signed, err := jwt.NewWithClaims(method, claims).SignedString(key)
	require.NoError(t, err)

	return signed
}

func TestVerify(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		token   func(t *testing.T) string
		wantErr bool
	}{
		{name: "a valid token", token: func(t *testing.T) string { return token(t, nil, signingKey, jwt.SigningMethodRS256) }},
		{name: "expired", wantErr: true, token: func(t *testing.T) string {
			return token(t, func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-time.Hour).Unix() }, signingKey, jwt.SigningMethodRS256)
		}},
		{name: "expired within the leeway", token: func(t *testing.T) string {
			return token(t, func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-10 * time.Second).Unix() }, signingKey, jwt.SigningMethodRS256)
		}},
		{name: "no expiry", wantErr: true, token: func(t *testing.T) string {
			return token(t, func(c jwt.MapClaims) { delete(c, "exp") }, signingKey, jwt.SigningMethodRS256)
		}},
		{name: "another issuer", wantErr: true, token: func(t *testing.T) string {
			return token(t, func(c jwt.MapClaims) { c["iss"] = "http://evil/realms/wallet" }, signingKey, jwt.SigningMethodRS256)
		}},
		{name: "signed with another key", wantErr: true, token: func(t *testing.T) string {
			return token(t, nil, otherKey, jwt.SigningMethodRS256)
		}},
		{name: "a symmetric token", wantErr: true, token: func(t *testing.T) string {
			return token(t, nil, []byte("secret"), jwt.SigningMethodHS256)
		}},
		{name: "no subject", wantErr: true, token: func(t *testing.T) string {
			return token(t, func(c jwt.MapClaims) { delete(c, "sub") }, signingKey, jwt.SigningMethodRS256)
		}},
		{name: "not a token", wantErr: true, token: func(*testing.T) string { return "not.a.token" }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			claims, err := verifier().Verify(tt.token(t))

			if tt.wantErr {
				require.ErrorIs(t, err, auth.ErrInvalidToken)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, &auth.Claims{Subject: "user-1", Username: "alice", ClientID: "wallet-app", Roles: []string{"customer"}, AccountID: "acc-001"}, claims)
		})
	}
}

func TestGuard_ChecksTheTokenAndTheRole(t *testing.T) {
	t.Parallel()

	gin.SetMode(gin.TestMode)

	router := gin.New()
	router.GET("/me", auth.Guard(verifier()), func(c *gin.Context) { c.String(http.StatusOK, auth.FromContext(c.Request.Context()).AccountID) })
	router.GET("/admin", auth.Guard(verifier(), auth.RoleAdmin), func(c *gin.Context) { c.Status(http.StatusOK) })

	customer := token(t, nil, signingKey, jwt.SigningMethodRS256)
	admin := token(t, func(c jwt.MapClaims) {
		c["realm_access"] = map[string]any{"roles": []string{"admin"}}
		delete(c, "account_id")
	}, signingKey, jwt.SigningMethodRS256)

	tests := []struct {
		name          string
		path          string
		authorization string
		want          int
		wantBody      string // the whole body of a success, part of the one of a refusal
	}{
		{name: "no token", path: "/me", want: http.StatusUnauthorized, wantBody: `"code":"authentication_required"`},
		{name: "not a bearer token", path: "/me", authorization: "Basic dXNlcjpwYXNz", want: http.StatusUnauthorized},
		{name: "an invalid token", path: "/me", authorization: "Bearer " + token(t, nil, otherKey, jwt.SigningMethodRS256), want: http.StatusUnauthorized, wantBody: `"code":"invalid_token","message":"Invalid or expired token: token signature is invalid"`},
		{name: "a customer reaches the handler with their account", path: "/me", authorization: "Bearer " + customer, want: http.StatusOK, wantBody: "acc-001"},
		{name: "a customer is not an admin", path: "/admin", authorization: "Bearer " + customer, want: http.StatusForbidden, wantBody: `"code":"role_required"`},
		{name: "an admin is", path: "/admin", authorization: "Bearer " + admin, want: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			request := httptest.NewRequest(http.MethodGet, tt.path, nil)
			if tt.authorization != "" {
				request.Header.Set("Authorization", tt.authorization)
			}

			response := httptest.NewRecorder()
			router.ServeHTTP(response, request)

			assert.Equal(t, tt.want, response.Code)

			if tt.want == http.StatusUnauthorized {
				assert.Contains(t, response.Header().Get("WWW-Authenticate"), "Bearer")
			}

			assert.Contains(t, response.Body.String(), tt.wantBody)
		})
	}
}

func TestCanUseAccount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		claims *auth.Claims
		want   bool
	}{
		{name: "no authentication", claims: nil, want: true},
		{name: "a customer on their account", claims: &auth.Claims{Roles: []string{"customer"}, AccountID: "acc-001"}, want: true},
		{name: "a customer on another account", claims: &auth.Claims{Roles: []string{"customer"}, AccountID: "acc-002"}, want: false},
		{name: "a customer without a wallet yet", claims: &auth.Claims{Roles: []string{"customer"}}, want: false},
		{name: "an admin on any account", claims: &auth.Claims{Roles: []string{"admin"}}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			if tt.claims != nil {
				ctx = auth.WithClaims(ctx, tt.claims)
			}

			assert.Equal(t, tt.want, auth.CanUseAccount(ctx, "acc-001"))
		})
	}
}

func TestGuard(t *testing.T) {
	t.Parallel()

	customer := "Bearer " + token(t, nil, signingKey, jwt.SigningMethodRS256)
	admin := "Bearer " + token(t, func(c jwt.MapClaims) { c["realm_access"] = map[string]any{"roles": []string{"admin"}} }, signingKey, jwt.SigningMethodRS256)

	tests := []struct {
		name          string
		roles         []string
		authorization string
		want          int
		wantRuns      bool
	}{
		{name: "a customer on an admin route", roles: []string{auth.RoleAdmin}, authorization: customer, want: http.StatusForbidden},
		{name: "no token on an admin route", roles: []string{auth.RoleAdmin}, want: http.StatusUnauthorized},
		{name: "an admin on an admin route", roles: []string{auth.RoleAdmin}, authorization: admin, want: http.StatusOK, wantRuns: true},
		{name: "any valid token on an open route", authorization: customer, want: http.StatusOK, wantRuns: true},
		{name: "no token on an open route", want: http.StatusUnauthorized},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runs := 0

			// The handler writes its answer, as a real one does: a guard that let it run and refused
			// afterwards would have done the work, whatever status it set
			router := gin.New()
			router.POST("/x", auth.Guard(verifier(), tt.roles...), func(c *gin.Context) {
				runs++
				c.JSON(http.StatusOK, gin.H{"done": true})
			})

			request := httptest.NewRequest(http.MethodPost, "/x", nil)
			if tt.authorization != "" {
				request.Header.Set("Authorization", tt.authorization)
			}

			response := httptest.NewRecorder()
			router.ServeHTTP(response, request)

			assert.Equal(t, tt.want, response.Code)
			assert.Equal(t, tt.wantRuns, runs == 1, "The handler must run only for a caller the guard lets through")
		})
	}
}

// The request line names the caller by the ids of the token, also when a role is missing, and tells
// why a token was refused without repeating it.
//
//nolint:paralleltest // captures the default logger of the process
func TestGuard_RequestLine(t *testing.T) {
	customer := token(t, nil, signingKey, jwt.SigningMethodRS256)
	expired := token(t, func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-time.Hour).Unix() }, signingKey, jwt.SigningMethodRS256)

	tests := []struct {
		name     string
		token    string
		wantUser any
		wantMsg  string
		wantWhy  string
	}{
		{name: "a caller without the role", token: customer, wantUser: "user-1", wantMsg: "GET /admin 403 role_required", wantWhy: "One of the roles admin is required"},
		{name: "expired", token: expired, wantMsg: "GET /admin 401 invalid_token", wantWhy: "Invalid or expired token: token is expired"},
		{name: "not a token", token: "MARKER", wantMsg: "GET /admin 401 invalid_token", wantWhy: "Invalid or expired token: token is malformed"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buffer bytes.Buffer

			previous := slog.Default()
			t.Cleanup(func() { slog.SetDefault(previous) })
			slog.SetDefault(logger.New(&buffer, "test-service"))

			router := gin.New()
			router.Use(middleware.RequestLogger())
			router.GET("/admin", auth.Guard(verifier(), auth.RoleAdmin), func(c *gin.Context) { c.Status(http.StatusOK) })

			request := httptest.NewRequest(http.MethodGet, "/admin", nil)
			request.Header.Set("Authorization", "Bearer "+tt.token)
			router.ServeHTTP(httptest.NewRecorder(), request)

			var record map[string]any
			require.NoError(t, json.Unmarshal(buffer.Bytes(), &record), "One line per request, got: %s", buffer.String())

			assert.Equal(t, tt.wantMsg, record["msg"])
			assert.Equal(t, tt.wantWhy, record["error.message"])
			assert.Equal(t, tt.wantUser, record["usr.id"])
			assert.Equal(t, tt.wantUser != nil, record["client.id"] == "wallet-app")
			assert.NotContains(t, buffer.String(), tt.token)
			assert.NotContains(t, buffer.String(), "alice", "The username is not an internal id")
			assert.NotContains(t, buffer.String(), "acc-001")
		})
	}
}

// The subject comes from a token the guard verified, and from nothing else.
func TestSubject(t *testing.T) {
	t.Parallel()

	valid := "Bearer " + token(t, nil, signingKey, jwt.SigningMethodRS256)

	tests := []struct {
		name          string
		authorization string
		guards        []gin.HandlerFunc
		want          string
	}{
		{name: "after the guard", authorization: valid, guards: []gin.HandlerFunc{auth.Guard(verifier())}, want: "user-1"},
		{name: "a public route, no token", want: ""},
		{name: "a public route, a token nobody verified", authorization: valid, want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := "not called"

			router := gin.New()
			router.POST("/x", append(tt.guards, func(c *gin.Context) { got = auth.Subject(c) })...)

			request := httptest.NewRequest(http.MethodPost, "/x", nil)
			request.Header.Set("Authorization", tt.authorization)
			router.ServeHTTP(httptest.NewRecorder(), request)

			assert.Equal(t, tt.want, got)
		})
	}
}
