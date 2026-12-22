// Package auth protects the APIs with the tokens of Keycloak.
//
// A request carries an access token of the realm in its Authorization header. The token is
// verified against the signing keys the issuer publishes (JWKS), and its subject, roles and
// account reach the handlers through the context. Customers act on their own account only;
// operators, and services using client credentials, have the role admin.
package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/MicahParks/keyfunc/v3"
	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"golang.org/x/sync/singleflight"
	"golang.org/x/time/rate"
)

// The realm roles the APIs know.
const (
	RoleCustomer = "customer"
	RoleAdmin    = "admin"
)

// leeway absorbs the clock difference between Keycloak and the services.
const leeway = 30 * time.Second

const (
	// keysRefreshInterval is how often the signing keys are fetched in the background.
	keysRefreshInterval = time.Hour
	// unknownKeyRefreshEvery is how often a token signed with an unknown key may fetch the keys
	// again, after the burst below. The library default, once in 5 minutes with nobody else
	// waiting, refused the tokens that arrived together after a start before Keycloak.
	unknownKeyRefreshEvery = time.Second
	// unknownKeyRefreshBurst is how many such fetches may run at once for different key IDs.
	unknownKeyRefreshBurst = 10
	// unknownKeyWaitMax is how long a request beyond the burst waits for its turn to fetch.
	unknownKeyWaitMax = 5 * time.Second
)

// ErrInvalidToken is returned for a token that is not valid: bad signature, expired, another issuer.
var ErrInvalidToken = errors.New("invalid token")

// Claims is who a token says the caller is.
type Claims struct {
	// The user, or the service account of a client.
	Subject string
	// The preferred username.
	Username string
	// The client the token was issued to (azp).
	ClientID string
	// The realm roles.
	Roles []string
	// The ledger account of a customer, set once their wallet exists. Empty for operators.
	AccountID string
}

// HasRole reports whether the caller has a realm role.
//
// It returns true if the token carries it.
func (c *Claims) HasRole(role string) bool {
	return c != nil && slices.Contains(c.Roles, role)
}

// tokenClaims is the shape of a Keycloak access token.
type tokenClaims struct {
	jwt.RegisteredClaims

	PreferredUsername string `json:"preferred_username"`
	AuthorizedParty   string `json:"azp"`
	AccountID         string `json:"account_id"`
	RealmAccess       struct {
		Roles []string `json:"roles"`
	} `json:"realm_access"`
}

// Verifier checks the tokens of one issuer.
type Verifier struct {
	keyfunc jwt.Keyfunc
	parser  *jwt.Parser
}

// NewVerifier creates a verifier that fetches the signing keys of the issuer and keeps them up to date.
//
//   - The keys are fetched in the background and again when a token names a key that is not known
//     yet, so a key rotation in Keycloak needs no restart. A service can start before Keycloak: the
//     first tokens after Keycloak is up fetch the keys (unknownKeyRefreshBurst at once, then one
//     every unknownKeyRefreshEvery), instead of being refused.
//   - issuer: the issuer the tokens must name, e.g. http://localhost:8180/realms/wallet.
//   - jwksURL: where the signing keys of the issuer are, as the service reaches it.
//
// It fails if the settings are missing.
func NewVerifier(ctx context.Context, issuer, jwksURL string) (*Verifier, error) {
	if issuer == "" || jwksURL == "" {
		return nil, errors.New("auth: the issuer and the JWKS URL are required")
	}

	remote, err := jwkset.NewStorageFromHTTP(jwksURL, jwkset.HTTPClientStorageOptions{
		Ctx: ctx,
		// Keycloak may not be up yet: the keys are fetched again when a token needs them
		NoErrorReturnFirstHTTPReq: true,
		RefreshInterval:           keysRefreshInterval,
		RefreshErrorHandler: func(ctx context.Context, err error) {
			slog.WarnContext(ctx, "Failed to fetch the signing keys", "url", jwksURL, "error", err)
		},
	})
	if err != nil {
		return nil, fmt.Errorf("auth: failed to set up the signing keys: %w", err)
	}

	storage, err := jwkset.NewHTTPClient(jwkset.HTTPClientOptions{
		HTTPURLs:          map[string]jwkset.Storage{jwksURL: remote},
		RateLimitWaitMax:  unknownKeyWaitMax,
		RefreshUnknownKID: rate.NewLimiter(rate.Every(unknownKeyRefreshEvery), unknownKeyRefreshBurst),
	})
	if err != nil {
		return nil, fmt.Errorf("auth: failed to set up the signing keys: %w", err)
	}

	keys, err := keyfunc.New(keyfunc.Options{Ctx: ctx, Storage: storage})
	if err != nil {
		return nil, fmt.Errorf("auth: failed to set up the signing keys: %w", err)
	}

	var refreshes singleflight.Group
	keyfunc := func(token *jwt.Token) (any, error) {
		keyID, ok := token.Header[jwkset.HeaderKID].(string)
		if !ok {
			return keys.Keyfunc(token)
		}

		key, err, _ := refreshes.Do(keyID, func() (any, error) {
			return keys.Keyfunc(token)
		})

		return key, err
	}

	return newVerifier(issuer, keyfunc), nil
}

// newVerifier creates a verifier with the keys given.
func newVerifier(issuer string, keys jwt.Keyfunc) *Verifier {
	return &Verifier{
		keyfunc: keys,
		parser: jwt.NewParser(
			jwt.WithIssuer(issuer),
			jwt.WithExpirationRequired(),
			jwt.WithLeeway(leeway),
			jwt.WithValidMethods([]string{"RS256", "RS384", "RS512", "PS256", "ES256"}),
		),
	}
}

// Verify checks a token and returns who it says the caller is.
//
// It returns the caller. The error is ErrInvalidToken if the token is not valid.
func (v *Verifier) Verify(token string) (*Claims, error) {
	var claims tokenClaims

	if _, err := v.parser.ParseWithClaims(token, &claims, v.keyfunc); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}

	if claims.Subject == "" {
		return nil, fmt.Errorf("%w: no subject", ErrInvalidToken)
	}

	return &Claims{
		Subject: claims.Subject, Username: claims.PreferredUsername, ClientID: claims.AuthorizedParty,
		Roles: claims.RealmAccess.Roles, AccountID: claims.AccountID,
	}, nil
}

// claimsKey is the context key of the caller.
type claimsKey struct{}

// WithClaims returns a context that carries the caller.
//
// It returns the context with the caller.
func WithClaims(ctx context.Context, claims *Claims) context.Context {
	return context.WithValue(ctx, claimsKey{}, claims)
}

// FromContext returns the caller of a request, or nil when the request was not authenticated.
//
// It returns the caller, or nil.
func FromContext(ctx context.Context) *Claims {
	claims, _ := ctx.Value(claimsKey{}).(*Claims)
	return claims
}

// authenticate checks the bearer token of a request and puts the caller in its context. It
// answers 401 and returns false for a request without a valid token. It never runs the rest of
// the chain: the caller decides what comes next.
func authenticate(c *gin.Context, verifier *Verifier) bool {
	token, found := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
	if !found || strings.TrimSpace(token) == "" {
		c.Header("WWW-Authenticate", `Bearer realm="wallet"`)
		middleware.Abort(c, http.StatusUnauthorized, middleware.CodeAuthenticationRequired, "Authentication required", nil)

		return false
	}

	claims, err := verifier.Verify(strings.TrimSpace(token))
	if err != nil {
		c.Header("WWW-Authenticate", `Bearer realm="wallet", error="invalid_token"`)
		middleware.Abort(c, http.StatusUnauthorized, middleware.CodeInvalidToken, "Invalid or expired token", refusal(err))

		return false
	}

	c.Request = c.Request.WithContext(WithClaims(c.Request.Context(), claims))
	middleware.SetUser(c, claims.Subject, claims.ClientID)

	return true
}

// refusal tells why a token was refused, in words that repeat nothing of the token: the text of the
// error may quote its header or its claims.
func refusal(err error) error {
	for _, reason := range []error{
		jwt.ErrTokenExpired,
		jwt.ErrTokenNotValidYet,
		jwt.ErrTokenInvalidIssuer,
		jwt.ErrTokenRequiredClaimMissing,
		jwt.ErrTokenMalformed,
		jwt.ErrTokenSignatureInvalid,
		// The key that signed it is not known, or the keys could not be fetched
		jwt.ErrTokenUnverifiable,
	} {
		if errors.Is(err, reason) {
			return middleware.Detail(reason.Error())
		}
	}

	return nil
}

// Guard requires a valid bearer token and, when roles are given, one of them. It puts the caller in
// the context of the request, and names them in its request line.
//
//   - roles: the roles any of which lets the caller through. None lets any valid token through.
//
// It answers 401 with WWW-Authenticate without a valid token, and 403 without one of the roles.
func Guard(verifier *Verifier, roles ...string) gin.HandlerFunc {
	return func(c *gin.Context) {
		// Authenticated and authorised before anything after it runs
		if !authenticate(c, verifier) {
			return
		}

		claims := FromContext(c.Request.Context())
		if len(roles) > 0 && !slices.ContainsFunc(roles, claims.HasRole) {
			middleware.Abort(c, http.StatusForbidden, middleware.CodeRoleRequired,
				"One of the roles "+strings.Join(roles, ", ")+" is required", nil)

			return
		}

		c.Next()
	}
}

// Subject returns the subject of the verified token of a request. The idempotency middleware uses it
// to tell whose key a request carries.
//
// It returns the subject, or an empty text when no guard authenticated the request. No token has an
// empty subject: Verify refuses it. The Authorization header is not read here, so a token nobody
// verified counts for nothing.
func Subject(c *gin.Context) string {
	claims := FromContext(c.Request.Context())
	if claims == nil {
		return ""
	}

	return claims.Subject
}

// CanUseAccount reports whether the caller of a request may act on an account: an administrator
// on any, a customer on their own only. Without authentication everyone may.
//
// It returns true if the caller may act on the account.
func CanUseAccount(ctx context.Context, accountID string) bool {
	claims := FromContext(ctx)

	switch {
	case claims == nil:
		return true
	case claims.HasRole(RoleAdmin):
		return true
	default:
		return claims.AccountID != "" && claims.AccountID == accountID
	}
}
