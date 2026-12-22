// Package keycloak is the part of the Keycloak admin API the identity-service uses.
package keycloak

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
)

// Errors of the client.
var (
	// ErrConflict is returned when Keycloak refuses a user that clashes with another, such as an e-mail already taken.
	ErrConflict = errors.New("keycloak: conflict")

	// ErrNotFound is returned for a user or role that does not exist.
	ErrNotFound = errors.New("keycloak: not found")

	// ErrRefused is returned for an answer that will not change if the call is made again, such as a 400 or a 403.
	ErrRefused = errors.New("keycloak: request refused")

	// ErrUnavailable is returned when Keycloak cannot be reached or answers 5xx: the call may succeed later.
	ErrUnavailable = errors.New("keycloak: unavailable")
)

const (
	// requestTimeout bounds one call to Keycloak.
	requestTimeout = 10 * time.Second

	// tokenMargin is how long before it expires a token is renewed.
	tokenMargin = 30 * time.Second

	// maxAnswer is the most that is read of an answer.
	maxAnswer = 1 << 20
)

// User is a user of the realm.
type User struct {
	// The id Keycloak gave it, the sub of its tokens.
	ID string `json:"id,omitempty"`
	// Its username.
	Username string `json:"username"`
	// Its e-mail.
	Email string `json:"email,omitempty"`
	// Its first name.
	FirstName string `json:"firstName,omitempty"`
	// Its last name.
	LastName string `json:"lastName,omitempty"`
	// Whether it can log in.
	Enabled bool `json:"enabled"`
	// Its attributes, such as external_id and wallet_id.
	Attributes map[string][]string `json:"attributes,omitempty"`
}

// Client calls the admin API of one realm with the client credentials of a service account.
type Client struct {
	baseURL      string
	realm        string
	clientID     string
	clientSecret string
	http         *http.Client

	mu      sync.Mutex
	token   string
	expires time.Time
}

// NewClient creates a new instance of Client.
//
// It returns the client. It asks for a token on its first call and renews it before it expires.
func NewClient(baseURL, realm, clientID, clientSecret string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"), realm: realm, clientID: clientID, clientSecret: clientSecret,
		// Its own connection pool: nothing else closes or reuses its connections.
		http: &http.Client{Timeout: requestTimeout, Transport: http.DefaultTransport.(*http.Transport).Clone()},
	}
}

// Ping checks that the realm answers, for the readiness probe.
//
// The error is ErrUnavailable if Keycloak cannot be reached or the realm does not answer.
func (c *Client) Ping(ctx context.Context) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/realms/"+url.PathEscape(c.realm), nil)
	if err != nil {
		return err
	}

	_, err = c.send(request, http.StatusOK, nil)

	return err
}

// FindByUsername returns the user with exactly this username, or nil if there is none.
//
// It returns the user, or nil.
func (c *Client) FindByUsername(ctx context.Context, username string) (_ *User, err error) {
	defer observe(ctx, "find_user", time.Now(), &err)

	var users []User

	query := url.Values{"username": {username}, "exact": {"true"}}
	if err := c.admin(ctx, http.MethodGet, "/users?"+query.Encode(), nil, http.StatusOK, &users); err != nil {
		return nil, err
	}

	for i := range users {
		if strings.EqualFold(users[i].Username, username) {
			return &users[i], nil
		}
	}

	return nil, nil
}

// Create creates a user.
//
//   - user: the user. Its ID is ignored.
//
// The error is ErrConflict if the username or the e-mail is taken.
func (c *Client) Create(ctx context.Context, user User) (_ string, err error) {
	defer observe(ctx, "create_user", time.Now(), &err, ErrConflict)

	user.ID = ""

	header, err := c.adminHeader(ctx, http.MethodPost, "/users", user, http.StatusCreated)
	if err != nil {
		return "", err
	}

	location := header.Get("Location")

	id := location[strings.LastIndex(location, "/")+1:]
	if id == "" {
		return "", fmt.Errorf("%w: no id in the Location of the new user", ErrRefused)
	}

	return id, nil
}

// AssignRealmRole gives a user a realm role. Giving a role the user has changes nothing.
//
// The error is ErrNotFound if the role or the user does not exist.
func (c *Client) AssignRealmRole(ctx context.Context, userID, role string) (err error) {
	defer observe(ctx, "assign_role", time.Now(), &err)

	var representation map[string]any
	if err := c.admin(ctx, http.MethodGet, "/roles/"+url.PathEscape(role), nil, http.StatusOK, &representation); err != nil {
		return err
	}

	return c.admin(ctx, http.MethodPost, "/users/"+url.PathEscape(userID)+"/role-mappings/realm",
		[]map[string]any{representation}, http.StatusNoContent, nil)
}

// Disable stops a user from logging in, keeping it and its attributes.
//
// The error is ErrNotFound if the user does not exist.
func (c *Client) Disable(ctx context.Context, userID string) (err error) {
	defer observe(ctx, "disable_user", time.Now(), &err, ErrNotFound)

	return c.update(ctx, userID, func(user map[string]any) { user["enabled"] = false })
}

// SetAttributes sets attributes of a user, keeping the others.
//
// The error is ErrNotFound if the user does not exist.
func (c *Client) SetAttributes(ctx context.Context, userID string, attributes map[string]string) (err error) {
	defer observe(ctx, "set_attributes", time.Now(), &err, ErrNotFound)

	return c.update(ctx, userID, func(user map[string]any) {
		current, _ := user["attributes"].(map[string]any)
		if current == nil {
			current = map[string]any{}
		}

		for name, value := range attributes {
			current[name] = []string{value}
		}

		user["attributes"] = current
	})
}

// observe writes the line of an operation that failed. Defer it at the start of the operation.
//
//   - start: when the operation started.
//   - err: where the operation leaves its error.
//   - expected: the errors that are an answer the service acts on, and not a failure of Keycloak.
func observe(ctx context.Context, operation string, start time.Time, err *error, expected ...error) {
	if *err == nil {
		return
	}

	for _, answer := range expected {
		if errors.Is(*err, answer) {
			return
		}
	}

	logger.DependencyFailure(ctx, logger.DependencyCall{
		Name: "keycloak", Operation: operation, Duration: time.Since(start), Kind: kindOf(*err), Err: *err,
	})
}

// kindOf tells how an operation failed. Empty leaves it to the logger.
func kindOf(err error) logger.DependencyKind {
	var network net.Error

	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &network) && network.Timeout():
		return logger.DependencyTimeout
	case errors.Is(err, ErrUnavailable):
		return logger.DependencyUnavailable
	case errors.Is(err, ErrRefused), errors.Is(err, ErrNotFound), errors.Is(err, ErrConflict):
		return logger.DependencyRefused
	}

	return ""
}

// update reads the whole representation of a user, changes it and writes it back: Keycloak
// replaces what a PUT leaves out, such as the attributes.
func (c *Client) update(ctx context.Context, userID string, change func(map[string]any)) error {
	path := "/users/" + url.PathEscape(userID)

	var user map[string]any
	if err := c.admin(ctx, http.MethodGet, path, nil, http.StatusOK, &user); err != nil {
		return err
	}

	change(user)

	return c.admin(ctx, http.MethodPut, path, user, http.StatusNoContent, nil)
}

// admin calls the admin API of the realm and decodes the answer into out.
func (c *Client) admin(ctx context.Context, method, path string, body any, want int, out any) error {
	request, err := c.adminRequest(ctx, method, path, body)
	if err != nil {
		return err
	}

	_, err = c.send(request, want, out)

	return err
}

// adminHeader calls the admin API and returns the headers of the answer.
func (c *Client) adminHeader(ctx context.Context, method, path string, body any, want int) (http.Header, error) {
	request, err := c.adminRequest(ctx, method, path, body)
	if err != nil {
		return nil, err
	}

	return c.send(request, want, nil)
}

// adminRequest builds an authenticated request to the admin API of the realm.
func (c *Client) adminRequest(ctx context.Context, method, path string, body any) (*http.Request, error) {
	token, err := c.accessToken(ctx)
	if err != nil {
		return nil, err
	}

	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("failed to encode the request: %w", err)
		}

		reader = bytes.NewReader(encoded)
	}

	request, err := http.NewRequestWithContext(ctx, method, c.baseURL+"/admin/realms/"+url.PathEscape(c.realm)+path, reader)
	if err != nil {
		return nil, err
	}

	request.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}

	return request, nil
}

// accessToken returns a token of the service account, asking for a new one when it is about to expire.
func (c *Client) accessToken(ctx context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.token != "" && time.Now().Before(c.expires) {
		return c.token, nil
	}

	form := url.Values{"grant_type": {"client_credentials"}, "client_id": {c.clientID}, "client_secret": {c.clientSecret}}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/realms/"+url.PathEscape(c.realm)+"/protocol/openid-connect/token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}

	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	var answer struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}

	if _, err := c.send(request, http.StatusOK, &answer); err != nil {
		return "", fmt.Errorf("failed to get a token for %s: %w", c.clientID, err)
	}

	c.token = answer.AccessToken
	c.expires = time.Now().Add(time.Duration(answer.ExpiresIn)*time.Second - tokenMargin)

	return c.token, nil
}

// send makes a request and decodes a successful answer into out, or classifies the failure.
func (c *Client) send(request *http.Request, want int, out any) (http.Header, error) {
	response, err := c.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("%w: %s %s: %w", ErrUnavailable, request.Method, request.URL.Path, err)
	}
	defer func() { _ = response.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(response.Body, maxAnswer))
	if err != nil {
		return nil, fmt.Errorf("%w: failed to read the answer: %w", ErrUnavailable, err)
	}

	if response.StatusCode != want {
		failure := fmt.Sprintf("%s %s answered %d%s", request.Method, request.URL.Path, response.StatusCode, errorCode(body))

		switch {
		case response.StatusCode == http.StatusConflict:
			return nil, fmt.Errorf("%w: %s", ErrConflict, failure)
		case response.StatusCode == http.StatusNotFound:
			return nil, fmt.Errorf("%w: %s", ErrNotFound, failure)
		case response.StatusCode >= http.StatusInternalServerError, response.StatusCode == http.StatusTooManyRequests:
			return nil, fmt.Errorf("%w: %s", ErrUnavailable, failure)
		default:
			return nil, fmt.Errorf("%w: %s", ErrRefused, failure)
		}
	}

	if out != nil && len(body) > 0 {
		if err := json.Unmarshal(body, out); err != nil {
			return nil, fmt.Errorf("%w: failed to decode the answer of %s: %w", ErrRefused, request.URL.Path, err)
		}
	}

	return response.Header, nil
}

// errorCode returns ": " and the error code of a refusal, or an empty text when it has none that is
// known. The rest of the answer is left out: Keycloak quotes the username or the e-mail it refused,
// and the text of an error reaches the logs.
func errorCode(body []byte) string {
	var answer struct {
		Error string `json:"error"`
	}

	if json.Unmarshal(body, &answer) != nil {
		return ""
	}

	switch answer.Error {
	case "invalid_client", "invalid_grant", "invalid_request", "invalid_scope", "unauthorized_client", "unknown_error":
		return ": " + answer.Error
	}

	return ""
}
