package service_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/google/uuid"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/entity"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/service"
	"github.com/guttosm/x-wallet/services/wallet-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type env struct {
	t       *testing.T
	pool    *pgxpool.Pool
	wallets service.WalletService
}

func newEnv(t *testing.T, failure service.Failure) *env {
	t.Helper()

	return &env{
		t: t, pool: testutil.NewMigratedPostgresPool(t, migrations.FS),
		wallets: service.NewWalletService(postgres.NewWalletRepository(), failure),
	}
}

func (e *env) inTx(fn func(ctx context.Context, tx pgx.Tx) error) error {
	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(e.t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	if err := fn(ctx, tx); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (e *env) create(onboardingID, name string) {
	e.t.Helper()

	envelope, err := events.New(events.Metadata{AggregateID: onboardingID, CorrelationID: "req-1", SagaID: onboardingID},
		&onboardingv1.CreateWallet{OnboardingId: onboardingID, UserId: "user-1", Name: name, Currency: "BRL"})
	require.NoError(e.t, err)

	require.NoError(e.t, e.inTx(func(ctx context.Context, tx pgx.Tx) error { return e.wallets.Handle(ctx, tx, envelope) }))
}

// published returns the events in the outbox, each checked against its schema, as "Type wallet reason".
func (e *env) published() []string {
	e.t.Helper()

	rows, err := e.pool.Query(context.Background(), "SELECT payload FROM outbox ORDER BY created_at, id")
	require.NoError(e.t, err)

	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	require.NoError(e.t, err)

	result := make([]string, 0, len(payloads))
	for _, payload := range payloads {
		envelope := contracttest.Conforms(e.t, payload)

		var fields struct {
			WalletID string `json:"wallet_id"`
			Reason   string `json:"reason"`
		}
		require.NoError(e.t, json.Unmarshal(envelope.Payload, &fields))

		result = append(result, fmt.Sprintf("%s %s %s", envelope.Type, fields.WalletID, fields.Reason))
	}

	return result
}

func (e *env) walletOf(onboardingID string) *entity.Wallet {
	e.t.Helper()

	var wallet *entity.Wallet

	require.NoError(e.t, e.inTx(func(ctx context.Context, tx pgx.Tx) error {
		var err error
		wallet, err = postgres.NewWalletRepository().FindByOnboarding(ctx, tx, onboardingID)

		return err
	}))

	return wallet
}

// A wallet per onboarding, announced with its account; a resent command opens nothing twice.
func TestHandle_OpensOneWalletPerOnboarding(t *testing.T) {
	t.Parallel()

	e := newEnv(t, service.Failure{Marker: "wallet-failure"})
	id := uuid.NewString()

	e.create(id, "Maria Silva")
	e.create(id, "Maria Silva")

	wallet := e.walletOf(id)
	require.NotNil(t, wallet)
	assert.Equal(t, entity.Active, wallet.Status)
	assert.Equal(t, "wal-"+wallet.ID, wallet.AccountID)
	assert.Equal(t, []string{"WalletCreated " + wallet.ID + " ", "WalletCreated " + wallet.ID + " "}, e.published(),
		"The resent command gets the wallet already open")
}

// Wallets refused on purpose, so the compensation of the onboarding can be shown.
func TestHandle_RefusesOnPurpose(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		failure service.Failure
		person  string
		refused bool
	}{
		{name: "the marker in the name", failure: service.Failure{Marker: "wallet-failure"}, person: "Maria Wallet-Failure Silva", refused: true},
		{name: "a name without the marker", failure: service.Failure{Marker: "wallet-failure"}, person: "Maria Silva", refused: false},
		{name: "every wallet", failure: service.Failure{Always: true}, person: "Maria Silva", refused: true},
		{name: "no marker refuses none by name", failure: service.Failure{}, person: "wallet-failure", refused: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newEnv(t, tt.failure)
			id := uuid.NewString()

			e.create(id, tt.person)

			if tt.refused {
				assert.Nil(t, e.walletOf(id))
				assert.Equal(t, []string{"WalletCreationFailed  " + service.ReasonForcedFailure}, e.published())

				return
			}

			assert.NotNil(t, e.walletOf(id))
		})
	}
}

// Blocking and unblocking are announced once each.
func TestBlockAndUnblock(t *testing.T) {
	t.Parallel()

	e := newEnv(t, service.Failure{})
	id := uuid.NewString()
	e.create(id, "Maria")

	wallet := e.walletOf(id)

	block := func(reason string) (*entity.Wallet, error) {
		var changed *entity.Wallet

		err := e.inTx(func(ctx context.Context, tx pgx.Tx) error {
			var err error
			changed, err = e.wallets.Block(ctx, tx, wallet.ID, reason)

			return err
		})

		return changed, err
	}

	blocked, err := block("suspected fraud")
	require.NoError(t, err)
	assert.Equal(t, entity.Blocked, blocked.Status)

	_, err = block("again")
	require.NoError(t, err, "Blocking a blocked wallet is not an error")

	_, err = block("  ")
	require.ErrorIs(t, err, entity.ErrInvalidChange)

	require.NoError(t, e.inTx(func(ctx context.Context, tx pgx.Tx) error {
		_, err := e.wallets.Unblock(ctx, tx, wallet.ID)
		return err
	}))

	assert.Equal(t, []string{
		"WalletCreated " + wallet.ID + " ",
		"WalletBlocked " + wallet.ID + " suspected fraud",
		"WalletUnblocked " + wallet.ID + " ",
	}, e.published(), "Each change is announced once, a block that changes nothing is not")

	for _, id := range []string{uuid.NewString(), "not-a-uuid"} {
		err := e.inTx(func(ctx context.Context, tx pgx.Tx) error {
			_, err := e.wallets.Block(ctx, tx, id, "x")
			return err
		})
		require.ErrorIs(t, err, service.ErrWalletNotFound)
	}
}
