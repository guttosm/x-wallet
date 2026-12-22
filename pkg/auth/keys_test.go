package auth_test

import (
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/guttosm/x-wallet/pkg/auth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// keycloak serves the public signing key as a JWK Set with key ID kid, once up is true. Before,
// it refuses the connection the way a Keycloak that is still starting does: 503.
func keycloak(t *testing.T, kid string, up *atomic.Bool) *httptest.Server {
	t.Helper()

	public := signingKey.PublicKey
	set := map[string]any{"keys": []map[string]any{{
		"kty": "RSA", "use": "sig", "alg": "RS256", "kid": kid,
		"n": base64.RawURLEncoding.EncodeToString(public.N.Bytes()),
		"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(public.E)).Bytes()),
	}}}
	body, err := json.Marshal(set)
	require.NoError(t, err)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !up.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)

	return server
}

func TestVerifierStartsBeforeKeycloak(t *testing.T) {
	t.Parallel()

	const kid = "key-1"

	var up atomic.Bool
	server := keycloak(t, kid, &up)

	// The service starts first: the first fetch of the keys fails
	v, err := auth.NewVerifier(t.Context(), issuer, server.URL)
	require.NoError(t, err)

	up.Store(true)

	signed := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": issuer, "sub": "user-1", "azp": "wallet-ops",
		"exp": time.Now().Add(5 * time.Minute).Unix(), "iat": time.Now().Unix(),
	})
	signed.Header["kid"] = kid
	raw, err := signed.SignedString(signingKey)
	require.NoError(t, err)

	// Requests that arrive together, as the first ones after a start do: one of them fetches the
	// keys and the others wait for it, instead of being refused for the 5 minutes of the default
	const requests = 10

	var wg sync.WaitGroup

	errs := make([]error, requests)
	for i := range requests {
		wg.Go(func() {
			_, errs[i] = v.Verify(raw)
		})
	}

	wg.Wait()

	for i, err := range errs {
		assert.NoError(t, err, "request %d", i)
	}
}

func TestVerifierCoalescesConcurrentRefreshes(t *testing.T) {
	t.Parallel()

	const kid = "key-1"
	const requests = 20

	public := signingKey.PublicKey
	set := map[string]any{"keys": []map[string]any{{
		"kty": "RSA", "use": "sig", "alg": "RS256", "kid": kid,
		"n": base64.RawURLEncoding.EncodeToString(public.N.Bytes()),
		"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(public.E)).Bytes()),
	}}}
	body, err := json.Marshal(set)
	require.NoError(t, err)

	var up atomic.Bool
	var refreshCount atomic.Int32
	refreshStarted := make(chan struct{}, 1)
	releaseRefresh := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !up.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		refreshCount.Add(1)
		select {
		case refreshStarted <- struct{}{}:
		default:
		}
		<-releaseRefresh
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)

	v, err := auth.NewVerifier(t.Context(), issuer, server.URL)
	require.NoError(t, err)
	up.Store(true)

	signed := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": issuer, "sub": "user-1",
		"exp": time.Now().Add(5 * time.Minute).Unix(), "iat": time.Now().Unix(),
	})
	signed.Header["kid"] = kid
	raw, err := signed.SignedString(signingKey)
	require.NoError(t, err)

	var ready sync.WaitGroup
	var wg sync.WaitGroup
	ready.Add(requests)
	errs := make([]error, requests)
	start := make(chan struct{})
	for i := range requests {
		wg.Go(func() {
			ready.Done()
			<-start
			_, errs[i] = v.Verify(raw)
		})
	}
	ready.Wait()
	close(start)

	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseRefresh) }) }
	defer release()

	select {
	case <-refreshStarted:
	case <-time.After(time.Second):
		t.Fatal("no JWKS refresh started")
	}
	time.Sleep(100 * time.Millisecond)
	release()
	wg.Wait()

	for i, err := range errs {
		assert.NoError(t, err, "request %d", i)
	}
	assert.Equal(t, int32(1), refreshCount.Load())
}
