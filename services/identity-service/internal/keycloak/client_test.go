package keycloak_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/guttosm/x-wallet/services/identity-service/internal/keycloak"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeKeycloak answers the part of the admin API the client uses, for one realm.
type fakeKeycloak struct {
	mu      sync.Mutex
	users   map[string]map[string]any // by id
	roles   map[string][]string       // realm roles by user id
	tokens  atomic.Int64
	failing int // answers every admin call with this status when not zero
}

func newFake(t *testing.T) (*fakeKeycloak, *keycloak.Client) {
	t.Helper()

	fake := &fakeKeycloak{users: map[string]map[string]any{}, roles: map[string][]string{}}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)

	return fake, keycloak.NewClient(server.URL, "wallet", "identity-service", "secret")
}

func (f *fakeKeycloak) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	path := r.URL.Path

	if path == "/realms/wallet/protocol/openid-connect/token" {
		f.tokens.Add(1)
		writeJSON(w, http.StatusOK, map[string]any{"access_token": "token", "expires_in": 300})

		return
	}

	if path == "/realms/wallet" {
		writeJSON(w, http.StatusOK, map[string]any{"realm": "wallet"})
		return
	}

	if r.Header.Get("Authorization") != "Bearer token" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}

	if f.failing != 0 {
		w.WriteHeader(f.failing)
		return
	}

	switch {
	case r.Method == http.MethodGet && path == "/admin/realms/wallet/users":
		found := []map[string]any{}
		for _, user := range f.users {
			if user["username"] == r.URL.Query().Get("username") {
				found = append(found, user)
			}
		}

		writeJSON(w, http.StatusOK, found)

	case r.Method == http.MethodPost && path == "/admin/realms/wallet/users":
		var user map[string]any
		_ = json.NewDecoder(r.Body).Decode(&user)

		for _, existing := range f.users {
			if existing["email"] == user["email"] || existing["username"] == user["username"] {
				writeJSON(w, http.StatusConflict, map[string]any{"errorMessage": "User exists with same email"})
				return
			}
		}

		id := "user-" + user["username"].(string)
		user["id"] = id
		f.users[id] = user
		w.Header().Set("Location", "http://keycloak/admin/realms/wallet/users/"+id)
		w.WriteHeader(http.StatusCreated)

	case r.Method == http.MethodGet && path == "/admin/realms/wallet/roles/customer":
		writeJSON(w, http.StatusOK, map[string]any{"id": "role-1", "name": "customer"})

	case r.Method == http.MethodPost && len(path) > len("/admin/realms/wallet/users/") && hasSuffix(path, "/role-mappings/realm"):
		id := path[len("/admin/realms/wallet/users/") : len(path)-len("/role-mappings/realm")]
		f.roles[id] = append(f.roles[id], "customer")
		w.WriteHeader(http.StatusNoContent)

	case r.Method == http.MethodGet && hasPrefix(path, "/admin/realms/wallet/users/"):
		user, ok := f.users[path[len("/admin/realms/wallet/users/"):]]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		writeJSON(w, http.StatusOK, user)

	case r.Method == http.MethodPut && hasPrefix(path, "/admin/realms/wallet/users/"):
		id := path[len("/admin/realms/wallet/users/"):]
		if _, ok := f.users[id]; !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		// Like Keycloak, a PUT replaces the user with what it carries
		var user map[string]any
		_ = json.NewDecoder(r.Body).Decode(&user)
		f.users[id] = user
		w.WriteHeader(http.StatusNoContent)

	default:
		w.WriteHeader(http.StatusBadRequest)
	}
}

func hasPrefix(s, prefix string) bool { return len(s) >= len(prefix) && s[:len(prefix)] == prefix }
func hasSuffix(s, suffix string) bool {
	return len(s) >= len(suffix) && s[len(s)-len(suffix):] == suffix
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func TestClient_CreateFindAndRole(t *testing.T) {
	t.Parallel()

	fake, client := newFake(t)
	ctx := context.Background()

	missing, err := client.FindByUsername(ctx, "onb-1")
	require.NoError(t, err)
	assert.Nil(t, missing)

	id, err := client.Create(ctx, keycloak.User{
		Username: "onb-1", Email: "maria@example.com", Enabled: true,
		Attributes: map[string][]string{"external_id": {"onb-1"}},
	})
	require.NoError(t, err)
	assert.Equal(t, "user-onb-1", id, "The id is read from the Location of the new user")

	found, err := client.FindByUsername(ctx, "onb-1")
	require.NoError(t, err)
	require.NotNil(t, found)
	assert.Equal(t, id, found.ID)

	_, err = client.Create(ctx, keycloak.User{Username: "onb-2", Email: "maria@example.com"})
	require.ErrorIs(t, err, keycloak.ErrConflict, "The e-mail is taken")

	require.NoError(t, client.AssignRealmRole(ctx, id, "customer"))
	assert.Equal(t, []string{"customer"}, fake.roles[id])

	assert.EqualValues(t, 1, fake.tokens.Load(), "The token is asked for once and reused")
}

// A PUT replaces the user: the client reads it whole first, so nothing set before is lost.
func TestClient_UpdatesKeepTheRestOfTheUser(t *testing.T) {
	t.Parallel()

	fake, client := newFake(t)
	ctx := context.Background()

	id, err := client.Create(ctx, keycloak.User{
		Username: "onb-1", Email: "maria@example.com", Enabled: true,
		Attributes: map[string][]string{"external_id": {"onb-1"}},
	})
	require.NoError(t, err)

	require.NoError(t, client.SetAttributes(ctx, id, map[string]string{"wallet_id": "w-1", "account_id": "wal-1"}))
	require.NoError(t, client.Disable(ctx, id))

	user := fake.users[id]
	assert.Equal(t, false, user["enabled"])
	assert.Equal(t, "maria@example.com", user["email"])
	assert.Equal(t, map[string]any{
		"external_id": []any{"onb-1"}, "wallet_id": []any{"w-1"}, "account_id": []any{"wal-1"},
	}, user["attributes"])

	require.ErrorIs(t, client.Disable(ctx, "nobody"), keycloak.ErrNotFound)
}

func TestClient_ClassifiesFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		status int
		want   error
	}{
		{status: http.StatusInternalServerError, want: keycloak.ErrUnavailable},
		{status: http.StatusServiceUnavailable, want: keycloak.ErrUnavailable},
		{status: http.StatusTooManyRequests, want: keycloak.ErrUnavailable},
		{status: http.StatusForbidden, want: keycloak.ErrRefused},
		{status: http.StatusBadRequest, want: keycloak.ErrRefused},
		{status: http.StatusConflict, want: keycloak.ErrConflict},
		{status: http.StatusNotFound, want: keycloak.ErrNotFound},
	}

	for _, tt := range tests {
		t.Run(http.StatusText(tt.status), func(t *testing.T) {
			t.Parallel()

			fake, client := newFake(t)
			fake.failing = tt.status

			_, err := client.FindByUsername(context.Background(), "onb-1")

			require.ErrorIs(t, err, tt.want)
		})
	}

	unreachable := keycloak.NewClient("http://127.0.0.1:1", "wallet", "x", "y")
	require.ErrorIs(t, unreachable.Ping(context.Background()), keycloak.ErrUnavailable)
}
