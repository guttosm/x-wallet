package service_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/chaos"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/service"
	"github.com/guttosm/x-wallet/services/kyc-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type env struct {
	t    *testing.T
	pool *pgxpool.Pool
	kyc  service.KYCService
}

func newEnv(t *testing.T, settings service.Settings) *env {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)

	return &env{t: t, pool: pool, kyc: service.NewKYCService(postgres.NewCheckRepository(), settings)}
}

// command builds a VerifyCustomer of an onboarding, as the onboarding-service sends it.
func command(t *testing.T, onboardingID string, message proto.Message) *events.Envelope {
	t.Helper()

	envelope, err := events.New(events.Metadata{AggregateID: onboardingID, CorrelationID: "req-1", SagaID: onboardingID}, message)
	require.NoError(t, err)

	return envelope
}

func (e *env) handle(envelope *events.Envelope) error {
	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(e.t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	if err := e.kyc.Handle(ctx, tx, envelope); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// answers returns the answers in the outbox, each checked against its schema, as "Type reason".
func (e *env) answers() []string {
	e.t.Helper()

	rows, err := e.pool.Query(context.Background(), "SELECT payload FROM outbox ORDER BY created_at, id")
	require.NoError(e.t, err)

	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	require.NoError(e.t, err)

	result := make([]string, 0, len(payloads))
	for _, payload := range payloads {
		envelope := contracttest.Conforms(e.t, payload)

		reason := ""
		if envelope.Type == "CustomerRejected" {
			var rejected struct {
				Reason string `json:"reason"`
			}
			require.NoError(e.t, json.Unmarshal(envelope.Payload, &rejected))
			reason = " " + rejected.Reason
		}

		result = append(result, envelope.Type+reason)
	}

	return result
}

func (e *env) checks() int {
	e.t.Helper()

	var n int
	require.NoError(e.t, e.pool.QueryRow(context.Background(), "SELECT count(*) FROM kyc_checks").Scan(&n))

	return n
}

func TestHandle_DecidesByTheCPF(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cpf  string
		want []string
	}{
		{name: "verified", cpf: "52998224725", want: []string{"CustomerVerified"}},
		{name: "on the deny list", cpf: "98765432100", want: []string{"CustomerRejected CPF on the deny list"}},
		{name: "invalid", cpf: "52998224726", want: []string{"CustomerRejected invalid CPF"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newEnv(t, service.Settings{})
			id := uuid.NewString()

			require.NoError(t, e.handle(command(t, id, &onboardingv1.VerifyCustomer{OnboardingId: id, Name: "Maria", Cpf: tt.cpf})))

			assert.Equal(t, tt.want, e.answers())
			assert.Equal(t, 1, e.checks())
		})
	}
}

// A command sent again by the saga is answered with the decision already taken.
func TestHandle_ResentCommandGetsTheSameAnswer(t *testing.T) {
	t.Parallel()

	e := newEnv(t, service.Settings{})
	id := uuid.NewString()

	require.NoError(t, e.handle(command(t, id, &onboardingv1.VerifyCustomer{OnboardingId: id, Cpf: "98765432100"})))

	// The resent command has another event id, and even another CPF would not change the decision
	require.NoError(t, e.handle(command(t, id, &onboardingv1.VerifyCustomer{OnboardingId: id, Cpf: "52998224725"})))

	assert.Equal(t, []string{"CustomerRejected CPF on the deny list", "CustomerRejected CPF on the deny list"}, e.answers())
	assert.Equal(t, 1, e.checks(), "The customer is checked once")
}

// An unstable provider.
func TestHandle_UnstableProvider(t *testing.T) {
	t.Parallel()

	t.Run("a check left unanswered stores and sends nothing", func(t *testing.T) {
		t.Parallel()

		e := newEnv(t, service.Settings{TimeoutRate: 1, Chance: func() float64 { return 0.5 }})
		id := uuid.NewString()

		require.NoError(t, e.handle(command(t, id, &onboardingv1.VerifyCustomer{OnboardingId: id, Cpf: "52998224725"})))

		assert.Empty(t, e.answers(), "The saga gets no answer and resends after its deadline")
		assert.Zero(t, e.checks(), "Nothing was decided, so the resent command is checked")
	})

	t.Run("a failed check is temporary", func(t *testing.T) {
		t.Parallel()

		e := newEnv(t, service.Settings{Faults: chaos.Faults{ErrorRate: 1}})
		id := uuid.NewString()

		err := e.handle(command(t, id, &onboardingv1.VerifyCustomer{OnboardingId: id, Cpf: "52998224725"}))

		require.ErrorIs(t, err, chaos.ErrInjected)
		assert.False(t, retry.IsPermanent(err))
		assert.Empty(t, e.answers())
	})
}

func TestHandle_IgnoresOtherCommandsAndRefusesBadOnes(t *testing.T) {
	t.Parallel()

	e := newEnv(t, service.Settings{})
	id := uuid.NewString()

	require.NoError(t, e.handle(command(t, id, &onboardingv1.ProvisionIdentity{OnboardingId: id})))
	assert.Empty(t, e.answers(), "Commands of the other steps are not for the kyc-service")

	err := e.handle(command(t, id, &onboardingv1.VerifyCustomer{OnboardingId: "not-a-uuid", Cpf: "52998224725"}))
	require.ErrorIs(t, err, service.ErrInvalidCommand)
	assert.True(t, retry.IsPermanent(err))

	fixture, err := events.Parse(contracttest.Fixture(t, "VerifyCustomer", 1))
	require.NoError(t, err)
	require.NoError(t, e.handle(fixture), "The fixture of the command is handled")
	assert.Equal(t, []string{"CustomerVerified"}, e.answers())
}
