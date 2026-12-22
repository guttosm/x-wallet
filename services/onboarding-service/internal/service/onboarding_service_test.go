package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/service"
	"github.com/guttosm/x-wallet/services/onboarding-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newService(t *testing.T) (service.OnboardingService, func(func(pgx.Tx) error) error) {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)

	engine, err := saga.NewEngine(service.Definition(time.Minute, 3))
	require.NoError(t, err)

	inTx := func(fn func(pgx.Tx) error) error {
		ctx := context.Background()

		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		if err := fn(tx); err != nil {
			return err
		}

		return tx.Commit(ctx)
	}

	return service.NewOnboardingService(pool, engine), inTx
}

func TestStart_Validates(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		request service.StartOnboarding
		wantErr bool
	}{
		{name: "valid", request: service.StartOnboarding{Name: "Maria Silva", Email: "maria@example.com", CPF: "529.982.247-25"}},
		{name: "no name", request: service.StartOnboarding{Name: "  ", Email: "maria@example.com", CPF: "52998224725"}, wantErr: true},
		{name: "not an e-mail", request: service.StartOnboarding{Name: "Maria", Email: "maria", CPF: "52998224725"}, wantErr: true},
		{name: "an e-mail with a display name", request: service.StartOnboarding{Name: "Maria", Email: "Maria <maria@example.com>", CPF: "52998224725"}, wantErr: true},
		{name: "a domain without a dot", request: service.StartOnboarding{Name: "Maria", Email: "maria@localhost", CPF: "52998224725"}, wantErr: true},
		{name: "a CPF too short", request: service.StartOnboarding{Name: "Maria", Email: "maria@example.com", CPF: "123"}, wantErr: true},
		{name: "a CPF too long", request: service.StartOnboarding{Name: "Maria", Email: "maria@example.com", CPF: "529982247250"}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			onboardings, inTx := newService(t)

			var started *service.Onboarding

			err := inTx(func(tx pgx.Tx) error {
				var err error
				started, err = onboardings.Start(context.Background(), tx, tt.request)

				return err
			})

			if tt.wantErr {
				require.ErrorIs(t, err, service.ErrInvalidOnboarding)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, saga.Running, started.Saga.Status)
			assert.Equal(t, service.StepKYC, started.Step)
			assert.Equal(t, "52998224725", started.Saga.Data["cpf"], "The CPF is kept as digits only")
			assert.Equal(t, "maria@example.com", started.Saga.Data["email"])
		})
	}
}

// A service without Temporal says so in words for the client, not in the name of a setting.
func TestStart_WithoutTemporal(t *testing.T) {
	t.Parallel()

	onboardings, inTx := newService(t)

	err := inTx(func(tx pgx.Tx) error {
		_, err := onboardings.Start(context.Background(), tx, service.StartOnboarding{
			Name: "Maria", Email: "maria@example.com", CPF: "52998224725", Engine: service.EngineTemporal,
		})

		return err
	})

	require.ErrorIs(t, err, service.ErrInvalidOnboarding)
	assert.EqualError(t, err, "invalid onboarding: the temporal engine is not available")
}

func TestGet_UnknownOnboardings(t *testing.T) {
	t.Parallel()

	onboardings, _ := newService(t)

	for _, id := range []string{"not-a-uuid", "0194f3b0-1a2b-7c3d-8e4f-5a6b7c8d9e01"} {
		_, err := onboardings.Get(context.Background(), id)
		require.ErrorIs(t, err, service.ErrOnboardingNotFound, id)
	}
}
