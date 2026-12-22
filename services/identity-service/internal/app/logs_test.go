package app_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	walletv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/wallet/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/identity-service/internal/app"
	"github.com/guttosm/x-wallet/services/identity-service/internal/keycloak"
	"github.com/guttosm/x-wallet/services/identity-service/internal/logtest"
	"github.com/guttosm/x-wallet/services/identity-service/internal/service"
	"github.com/guttosm/x-wallet/services/identity-service/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

var logs *logtest.Recorder

func TestMain(m *testing.M) {
	logs = logtest.Install()

	m.Run()
}

// noDeadLetters takes the dead letters and forgets them.
type noDeadLetters struct{}

func (noDeadLetters) Publish(context.Context, ...messaging.Message) error { return nil }

// fakeKeycloak keeps the users it is given, and quotes them in its refusals as Keycloak can.
type fakeKeycloak struct {
	mu    sync.Mutex
	users map[string]map[string]any // by username

	// refuse answers the next admin calls whose method and path end like this with a status
	refuse string
	status int
}

func (f *fakeKeycloak) set(refuse string, status int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.refuse, f.status = refuse, status
}

func (f *fakeKeycloak) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	const users = "/admin/realms/wallet/users"

	path := r.URL.Path
	id := strings.TrimPrefix(path, users+"/")

	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)

	answer := func(status int, value any) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(value)
	}

	if f.refuse != "" && strings.HasSuffix(r.Method+" "+path, f.refuse) {
		answer(f.status, map[string]any{"error": "Zulmira Marker", "errorMessage": "User Zulmira Marker <zulmira@marker.example> refused"})
		return
	}

	switch {
	case strings.HasSuffix(path, "/token"):
		answer(http.StatusOK, map[string]any{"access_token": "opaque", "expires_in": 300})
	case r.Method == http.MethodGet && path == users:
		found := []any{}
		if user, ok := f.users[r.URL.Query().Get("username")]; ok {
			found = append(found, user)
		}

		answer(http.StatusOK, found)
	case r.Method == http.MethodPost && path == users:
		for _, user := range f.users {
			if user["email"] == body["email"] {
				answer(http.StatusConflict, map[string]any{"errorMessage": "User exists with email zulmira@marker.example"})
				return
			}
		}

		username := body["username"].(string)
		body["id"] = username
		f.users[username] = body
		w.Header().Set("Location", "http://keycloak"+users+"/"+username)
		w.WriteHeader(http.StatusCreated)
	case strings.HasSuffix(path, "/roles/customer"):
		answer(http.StatusOK, map[string]any{"name": "customer"})
	case strings.HasSuffix(path, "/role-mappings/realm"):
		w.WriteHeader(http.StatusNoContent)
	case f.users[id] == nil:
		answer(http.StatusNotFound, map[string]any{"error": "User not found"})
	case r.Method == http.MethodPut:
		f.users[id] = body
		w.WriteHeader(http.StatusNoContent)
	default:
		answer(http.StatusOK, f.users[id])
	}
}

func newHandler(t *testing.T) (messaging.Handler, *fakeKeycloak, *pgxpool.Pool) {
	t.Helper()

	fake := &fakeKeycloak{users: map[string]map[string]any{}}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)

	// The username is the onboarding id, and so is the user id of the fake
	handler, err := app.NewEventHandler(pool, service.NewIdentityService(keycloak.NewClient(server.URL, "wallet", "identity-service", "s3cr3t-value")),
		noDeadLetters{}, retry.Policy{MaxAttempts: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, Multiplier: 2})
	require.NoError(t, err)

	return handler, fake, pool
}

func messageOf(t *testing.T, onboardingID string, payload proto.Message) messaging.Message {
	t.Helper()

	envelope, err := events.New(events.Metadata{AggregateID: onboardingID, CorrelationID: "req-1", SagaID: onboardingID}, payload)
	require.NoError(t, err)

	value, err := json.Marshal(envelope)
	require.NoError(t, err)

	return messaging.Message{Topic: events.Topic(events.AggregateOnboarding), Key: onboardingID, Value: value}
}

// deliver hands a message to the handler as the subscriber does, with the line that ends it.
func deliver(t *testing.T, handler messaging.Handler, message messaging.Message) {
	t.Helper()

	delivery := messaging.NewDelivery(message.Topic, 0, 0, service.ConsumerName, "", "")
	err := handler(messaging.WithDelivery(context.Background(), delivery), message)
	delivery.Log(context.Background(), time.Millisecond, err)

	require.NoError(t, err)
}

func provision(t *testing.T, id string) messaging.Message {
	t.Helper()

	return messageOf(t, id, &onboardingv1.ProvisionIdentity{OnboardingId: id, Name: "Zulmira Marker", Email: "zulmira@marker.example"})
}

func deprovision(t *testing.T, id string) messaging.Message {
	t.Helper()

	return messageOf(t, id, &onboardingv1.DeprovisionIdentity{OnboardingId: id, UserId: id, Reason: "cancelled: Zulmira Marker asked, CPF 11144477735"})
}

func TestLogs_TheLoginOfAnOnboarding(t *testing.T) {
	t.Parallel()

	handler, _, _ := newHandler(t)
	id := uuid.NewString()

	first, undo := provision(t, id), deprovision(t, id)
	wallet := &walletv1.WalletCreated{OnboardingId: id, UserId: id, WalletId: "w-1", AccountId: "wal-marker", Currency: "BRL"}

	for _, message := range []messaging.Message{
		first, first, // delivered twice
		provision(t, id), // sent again by the saga
		messageOf(t, id, wallet),
		undo, undo,
		deprovision(t, id),
	} {
		deliver(t, handler, message)
	}

	require.Equal(t, []string{
		"identity.provisioned success",
		"identity.provisioned success (already_provisioned)",
		"identity.deprovisioned success",
		"identity.deprovisioned success (already_deprovisioned)",
	}, logs.Decisions("saga_id", id))

	for _, line := range logs.With("onboarding_id", id) {
		assert.Equal(t, "success", line["evt.outcome"])
		assert.Equal(t, id, line["usr.id"])
	}

	recorded := logs.With("msg", "Wallet recorded on the login")
	require.Len(t, recorded, 1)
	assert.Equal(t, "w-1", recorded[0]["wallet_id"])

	assertClean(t)
}

func TestLogs_ALoginRefusedAndOneThatNeverExisted(t *testing.T) {
	t.Parallel()

	handler, _, _ := newHandler(t)
	id, second := uuid.NewString(), uuid.NewString()

	deliver(t, handler, provision(t, id))

	refused := provision(t, second)
	deliver(t, handler, refused)
	deliver(t, handler, refused)
	deliver(t, handler, deprovision(t, second))

	require.Equal(t, []string{
		"identity.provisioned failure (email_taken)",
		"identity.deprovisioned success (no_login)",
	}, logs.Decisions("saga_id", second))

	line := logs.With("onboarding_id", second)[0]
	assert.Equal(t, "identity.provisioned", line["evt.name"])
	assert.Equal(t, "failure", line["evt.outcome"])
	assert.Equal(t, "email_taken", line["evt.reason"])

	for _, line := range logs.With("saga_id", second) {
		assert.NotContains(t, line, "dependency.name", "An e-mail that is taken is not a failure of Keycloak")
	}

	assertClean(t)
}

// The user is created and then the role is refused: nothing was decided until the retry.
func TestLogs_NothingForALoginRolledBack(t *testing.T) {
	t.Parallel()

	handler, fake, _ := newHandler(t)
	id := uuid.NewString()

	fake.set("/role-mappings/realm", http.StatusServiceUnavailable)
	deliver(t, handler, provision(t, id))

	assert.Empty(t, logs.Decisions("saga_id", id))

	var failures []any

	for _, line := range logs.With("dependency.operation", "assign_role") {
		if line["saga_id"] == id {
			failures = append(failures, line["msg"])
		}
	}

	assert.Equal(t, []any{"keycloak assign_role unavailable", "keycloak assign_role unavailable"}, failures, "One line per attempt")

	fake.set("", 0)
	deliver(t, handler, provision(t, id))
	assert.Equal(t, []string{"identity.provisioned success (already_provisioned)"}, logs.Decisions("saga_id", id))

	assertClean(t)
}

// Keycloak quotes the customer in what it refuses, and the text goes in three lines: the one of the
// call, the one of the retry and the one of the dead letter.
func TestLogs_ARefusalOfKeycloakDoesNotQuoteTheCustomer(t *testing.T) {
	t.Parallel()

	handler, fake, _ := newHandler(t)
	id := uuid.NewString()

	fake.set("POST /admin/realms/wallet/users", http.StatusBadRequest)
	deliver(t, handler, provision(t, id))

	lines := logs.With("saga_id", id)
	require.Len(t, lines, 2)
	assert.Equal(t, "keycloak create_user refused", lines[0]["msg"])
	assert.Equal(t, "refused", lines[0]["error.kind"])
	assert.Equal(t, "keycloak: request refused: POST /admin/realms/wallet/users answered 400", lines[0]["error.cause"])
	assert.Equal(t, "dead_lettered", lines[1]["outcome"])

	assertClean(t)
}

// assertClean fails if anything the tests of the package sent about the customer was logged.
func assertClean(t *testing.T) {
	t.Helper()

	text := logs.Text()
	for _, marker := range []string{"Zulmira", "Marker", "marker.example", "11144477735", "wal-", "s3cr3t-value", "opaque"} {
		assert.NotContains(t, text, marker)
	}
}
