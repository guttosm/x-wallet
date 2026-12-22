package stack

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// The operator client of the realm (deploy/keycloak): its service account has the role admin,
// so the suites may act on any account.
const (
	keycloakURL      = "http://127.0.0.1:8180"
	tokenPath        = "/realms/wallet/protocol/openid-connect/token" //nolint:gosec // G101: a URL path, not a credential
	operatorClient   = "wallet-ops"
	operatorSecret   = "wallet-ops-secret" //nolint:gosec // G101: the development secret of the local realm (deploy/keycloak), as in docker-compose.yml
	tokenRenewMargin = 30 * time.Second
)

// tokens fetches and caches the access token of the operator client.
type tokens struct {
	client *http.Client

	mu      sync.Mutex
	token   string
	expires time.Time
}

// get returns a valid token, asking Keycloak for a new one when the last one is about to expire.
func (t *tokens) get(ctx context.Context) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.token != "" && time.Now().Before(t.expires) {
		return t.token, nil
	}

	form := url.Values{"grant_type": {"client_credentials"}, "client_id": {operatorClient}, "client_secret": {operatorSecret}}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, keycloakURL+tokenPath, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}

	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	response, err := t.client.Do(request)
	if err != nil {
		return "", fmt.Errorf("failed to reach Keycloak for a token: %w", err)
	}
	defer func() { _ = response.Body.Close() }()

	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("keycloak refused a token: %s", response.Status)
	}

	var answer struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.NewDecoder(response.Body).Decode(&answer); err != nil {
		return "", fmt.Errorf("failed to read the token: %w", err)
	}

	t.token = answer.AccessToken
	t.expires = time.Now().Add(time.Duration(answer.ExpiresIn)*time.Second - tokenRenewMargin)

	return t.token, nil
}

// bearer adds the token of the operator to every request it carries.
type bearer struct {
	base   http.RoundTripper
	tokens *tokens
}

// RoundTrip sends the request with the token. Without Keycloak it goes without one: a stack
// without authentication accepts it, and one with authentication answers 401, which names the problem.
func (b *bearer) RoundTrip(request *http.Request) (*http.Response, error) {
	token, err := b.tokens.get(request.Context())
	if err != nil {
		return b.base.RoundTrip(request)
	}

	authorized := request.Clone(request.Context())
	authorized.Header.Set("Authorization", "Bearer "+token)

	return b.base.RoundTrip(authorized)
}

// Token returns an access token of the operator client, for callers outside this package such as
// the k6 driver.
//
// It fails if Keycloak cannot give one.
func (s *Stack) Token(ctx context.Context) (string, error) {
	return s.tokens.get(ctx)
}

// waitForTokens waits until Keycloak gives a token.
func (s *Stack) waitForTokens(ctx context.Context) error {
	return poll(ctx, func(ctx context.Context) error {
		_, err := s.tokens.get(ctx)
		return err
	})
}
