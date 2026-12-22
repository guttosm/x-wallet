package app_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/app"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/service"
	"github.com/guttosm/x-wallet/services/onboarding-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fixtureOnboarding is the onboarding the fixtures of the saga are about.
const fixtureOnboarding = "0194f3b0-1a2b-7c3d-8e4f-5a6b7c8d9e01"

type deadLetters struct {
	mu       sync.Mutex
	messages []messaging.Message
}

func (d *deadLetters) Publish(_ context.Context, messages ...messaging.Message) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.messages = append(d.messages, messages...)

	return nil
}

// startFixtureOnboarding starts the saga of the fixtures, as POST /onboardings does with a new id.
func startFixtureOnboarding(t *testing.T, pool *pgxpool.Pool, engine *saga.Engine) {
	t.Helper()

	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)

	_, err = engine.Start(ctx, tx, fixtureOnboarding, saga.Data{
		"onboarding_id": fixtureOnboarding, "name": "Maria Silva", "email": "maria@example.com",
		"cpf": "52998224725", "currency": "BRL",
	})
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
}

// sent returns the commands and events the saga published, each checked against its schema.
func sent(t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()

	rows, err := pool.Query(context.Background(), "SELECT payload FROM outbox ORDER BY created_at, id")
	require.NoError(t, err)

	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	require.NoError(t, err)

	types := make([]string, 0, len(payloads))
	for _, payload := range payloads {
		envelope := contracttest.Conforms(t, payload)
		assert.Equal(t, fixtureOnboarding, envelope.SagaID)
		assert.Equal(t, fixtureOnboarding, envelope.AggregateID, "Every message of an onboarding is keyed by it, so they stay in order")

		types = append(types, envelope.Type)
	}

	return types
}

// The whole saga driven by the fixtures of the answers, as they come off their topics.
func TestStepHandler_DrivesTheSaga(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		answers    []string
		wantStatus saga.Status
		wantSent   []string
	}{
		{
			name:       "completed",
			answers:    []string{"CustomerVerified", "IdentityProvisioned", "WalletCreated"},
			wantStatus: saga.Completed,
			wantSent:   []string{"VerifyCustomer", "ProvisionIdentity", "CreateWallet", "OnboardingCompleted"},
		},
		{
			name:       "rejected by KYC",
			answers:    []string{"CustomerRejected"},
			wantStatus: saga.Rejected,
			wantSent:   []string{"VerifyCustomer", "OnboardingRejected"},
		},
		{
			name:       "identity refused",
			answers:    []string{"CustomerVerified", "IdentityProvisionFailed"},
			wantStatus: saga.Failed,
			wantSent:   []string{"VerifyCustomer", "ProvisionIdentity", "OnboardingFailed"},
		},
		{
			name:       "wallet failed, identity deprovisioned",
			answers:    []string{"CustomerVerified", "IdentityProvisioned", "WalletCreationFailed", "IdentityDeprovisioned"},
			wantStatus: saga.Failed,
			wantSent:   []string{"VerifyCustomer", "ProvisionIdentity", "CreateWallet", "DeprovisionIdentity", "OnboardingFailed"},
		},
	}

	topics := map[string]string{
		"CustomerVerified": "wallet.kyc.events", "CustomerRejected": "wallet.kyc.events",
		"IdentityProvisioned": "wallet.identity.events", "IdentityProvisionFailed": "wallet.identity.events",
		"IdentityDeprovisioned": "wallet.identity.events",
		"WalletCreated":         "wallet.wallet.events", "WalletCreationFailed": "wallet.wallet.events",
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
			engine, err := saga.NewEngine(service.Definition(time.Minute, 3))
			require.NoError(t, err)

			onboardings := service.NewOnboardingService(pool, engine)
			dlq := &deadLetters{}

			handle, err := app.NewStepHandler(pool, onboardings, dlq,
				retry.Policy{MaxAttempts: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, Multiplier: 2})
			require.NoError(t, err)

			startFixtureOnboarding(t, pool, engine)

			for _, answer := range tt.answers {
				message := messaging.Message{Topic: topics[answer], Key: fixtureOnboarding, Value: contracttest.Fixture(t, answer, 1)}

				// At-least-once delivery: every answer arrives twice
				require.NoError(t, handle(context.Background(), message))
				require.NoError(t, handle(context.Background(), message))
			}

			onboarding, err := onboardings.Get(context.Background(), fixtureOnboarding)
			require.NoError(t, err)

			assert.Equal(t, tt.wantStatus, onboarding.Saga.Status)
			assert.Equal(t, tt.wantSent, sent(t, pool))
			assert.Empty(t, dlq.messages)
		})
	}
}

// The wallet topic also carries the blocks of wallets, which belong to no onboarding.
func TestStepHandler_IgnoresEventsOfNoStep(t *testing.T) {
	t.Parallel()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	engine, err := saga.NewEngine(service.Definition(time.Minute, 3))
	require.NoError(t, err)

	dlq := &deadLetters{}
	handle, err := app.NewStepHandler(pool, service.NewOnboardingService(pool, engine), dlq, retry.DefaultPolicy())
	require.NoError(t, err)

	blocked := messaging.Message{Topic: events.Topic(events.AggregateWallet), Value: contracttest.Fixture(t, "WalletBlocked", 1)}

	require.NoError(t, handle(context.Background(), blocked))
	assert.Empty(t, dlq.messages)
}
