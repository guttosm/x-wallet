package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	walletv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/wallet/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/identity-service/internal/keycloak"
	"github.com/guttosm/x-wallet/services/identity-service/internal/service"
	"github.com/guttosm/x-wallet/services/identity-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// directory is an identity provider in memory.
type directory struct {
	mu      sync.Mutex
	users   map[string]*keycloak.User // by id
	roles   map[string][]string
	creates int
	down    bool
}

func newDirectory() *directory {
	return &directory{users: map[string]*keycloak.User{}, roles: map[string][]string{}}
}

var errDown = fmt.Errorf("%w: connection refused", keycloak.ErrUnavailable)

func (d *directory) FindByUsername(_ context.Context, username string) (*keycloak.User, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.down {
		return nil, errDown
	}

	for _, user := range d.users {
		if user.Username == username {
			found := *user
			return &found, nil
		}
	}

	return nil, nil
}

func (d *directory) Create(_ context.Context, user keycloak.User) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	for _, existing := range d.users {
		if existing.Email == user.Email {
			return "", fmt.Errorf("%w: User exists with same email", keycloak.ErrConflict)
		}
	}

	d.creates++
	user.ID = "user-" + user.Username
	d.users[user.ID] = &user

	return user.ID, nil
}

func (d *directory) AssignRealmRole(_ context.Context, userID, role string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.roles[userID] = append(d.roles[userID], role)

	return nil
}

func (d *directory) Disable(_ context.Context, userID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	user, ok := d.users[userID]
	if !ok {
		return keycloak.ErrNotFound
	}

	user.Enabled = false

	return nil
}

func (d *directory) SetAttributes(_ context.Context, userID string, attributes map[string]string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	user, ok := d.users[userID]
	if !ok {
		return fmt.Errorf("%w: user %s", keycloak.ErrNotFound, userID)
	}

	for name, value := range attributes {
		user.Attributes[name] = []string{value}
	}

	return nil
}

type env struct {
	t         *testing.T
	pool      *pgxpool.Pool
	directory *directory
	service   service.IdentityService
}

func newEnv(t *testing.T) *env {
	t.Helper()

	dir := newDirectory()

	return &env{t: t, pool: testutil.NewMigratedPostgresPool(t, migrations.FS), directory: dir, service: service.NewIdentityService(dir)}
}

func (e *env) handle(onboardingID string, message proto.Message) error {
	e.t.Helper()

	envelope, err := events.New(events.Metadata{AggregateID: onboardingID, CorrelationID: "req-1", SagaID: onboardingID}, message)
	require.NoError(e.t, err)

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(e.t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	if err := e.service.Handle(ctx, tx, envelope); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// answers returns the answers in the outbox, each checked against its schema, as "Type field=value".
func (e *env) answers() []string {
	e.t.Helper()

	rows, err := e.pool.Query(context.Background(), "SELECT payload FROM outbox ORDER BY created_at, id")
	require.NoError(e.t, err)

	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	require.NoError(e.t, err)

	result := make([]string, 0, len(payloads))
	for _, payload := range payloads {
		envelope := contracttest.Conforms(e.t, payload)

		var fields struct {
			UserID string `json:"user_id"`
			Reason string `json:"reason"`
		}
		require.NoError(e.t, json.Unmarshal(envelope.Payload, &fields))

		result = append(result, fmt.Sprintf("%s user=%s reason=%s", envelope.Type, fields.UserID, fields.Reason))
	}

	return result
}

func TestProvision(t *testing.T) {
	t.Parallel()

	e := newEnv(t)
	id := uuid.NewString()
	command := &onboardingv1.ProvisionIdentity{OnboardingId: id, Name: "Maria da Silva", Email: "Maria@Example.com"}

	require.NoError(t, e.handle(id, command))

	// The command sent again by the saga finds the user the first one created
	require.NoError(t, e.handle(id, command))

	userID := "user-" + id
	user := e.directory.users[userID]

	require.NotNil(t, user)
	assert.Equal(t, 1, e.directory.creates, "The user is created once")
	assert.Equal(t, "maria@example.com", user.Email)
	assert.Equal(t, "Maria", user.FirstName)
	assert.Equal(t, "da Silva", user.LastName)
	assert.Equal(t, []string{id}, user.Attributes[service.AttributeExternalID])
	assert.Contains(t, e.directory.roles[userID], service.CustomerRole, "every customer has the role customer")
	assert.Equal(t, []string{
		"IdentityProvisioned user=" + userID + " reason=",
		"IdentityProvisioned user=" + userID + " reason=",
	}, e.answers())
}

func TestProvision_EmailTaken(t *testing.T) {
	t.Parallel()

	e := newEnv(t)
	first, second := uuid.NewString(), uuid.NewString()

	require.NoError(t, e.handle(first, &onboardingv1.ProvisionIdentity{OnboardingId: first, Email: "maria@example.com"}))
	require.NoError(t, e.handle(second, &onboardingv1.ProvisionIdentity{OnboardingId: second, Email: "maria@example.com"}))

	assert.Equal(t, "IdentityProvisionFailed user= reason="+service.ReasonEmailTaken, e.answers()[1])
}

// A login is disabled when the onboarding fails, and one that never existed is fine.
func TestDeprovision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		provisioned bool
	}{
		{name: "an existing login is disabled", provisioned: true},
		{name: "a login that never existed is tolerated", provisioned: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newEnv(t)
			id := uuid.NewString()

			if tt.provisioned {
				require.NoError(t, e.handle(id, &onboardingv1.ProvisionIdentity{OnboardingId: id, Email: "maria@example.com"}))
			}

			command := &onboardingv1.DeprovisionIdentity{OnboardingId: id, Reason: "wallet failed"}
			require.NoError(t, e.handle(id, command))
			require.NoError(t, e.handle(id, command), "Deprovisioning twice changes nothing")

			answers := e.answers()
			last := answers[len(answers)-1]

			if tt.provisioned {
				assert.False(t, e.directory.users["user-"+id].Enabled)
				assert.Equal(t, "IdentityDeprovisioned user=user-"+id+" reason=", last)
			} else {
				assert.Equal(t, "IdentityDeprovisioned user= reason=", last)
			}
		})
	}
}

// The wallet and its account are recorded on the login, so the account reaches the tokens.
func TestWalletCreated_IsRecordedOnTheLogin(t *testing.T) {
	t.Parallel()

	e := newEnv(t)
	id := uuid.NewString()

	require.NoError(t, e.handle(id, &onboardingv1.ProvisionIdentity{OnboardingId: id, Email: "maria@example.com"}))
	require.NoError(t, e.handle(id, &walletv1.WalletCreated{OnboardingId: id, UserId: "user-" + id, WalletId: "w-1", AccountId: "wal-w-1"}))

	user := e.directory.users["user-"+id]
	assert.Equal(t, []string{"w-1"}, user.Attributes[service.AttributeWalletID])
	assert.Equal(t, []string{"wal-w-1"}, user.Attributes[service.AttributeAccountID])
	assert.Len(t, e.answers(), 1, "Recording the wallet answers nothing")

	require.NoError(t, e.handle(id, &walletv1.WalletCreated{OnboardingId: id, UserId: "nobody", WalletId: "w-2"}),
		"A wallet of a login that is gone is logged, not dead-lettered")
}

func TestHandle_Failures(t *testing.T) {
	t.Parallel()

	t.Run("keycloak down is retried", func(t *testing.T) {
		t.Parallel()

		e := newEnv(t)
		e.directory.down = true
		id := uuid.NewString()

		err := e.handle(id, &onboardingv1.ProvisionIdentity{OnboardingId: id, Email: "maria@example.com"})

		require.ErrorIs(t, err, keycloak.ErrUnavailable)
		assert.False(t, retry.IsPermanent(err))
		assert.Empty(t, e.answers())
	})

	t.Run("a command without an onboarding is dead-lettered", func(t *testing.T) {
		t.Parallel()

		e := newEnv(t)
		err := e.handle(uuid.NewString(), &onboardingv1.ProvisionIdentity{OnboardingId: "nope"})

		require.True(t, retry.IsPermanent(err))
		require.True(t, errors.Is(err, service.ErrInvalidEvent))
	})

	t.Run("other events are ignored", func(t *testing.T) {
		t.Parallel()

		e := newEnv(t)
		id := uuid.NewString()

		require.NoError(t, e.handle(id, &onboardingv1.VerifyCustomer{OnboardingId: id}))
		assert.Empty(t, e.answers())
	})
}
