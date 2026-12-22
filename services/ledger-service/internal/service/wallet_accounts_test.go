package service_test

import (
	"context"
	"testing"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
	"github.com/guttosm/x-wallet/services/ledger-service/migrations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The account of the wallet of the fixtures.
const walletAccount = "wal-0194f3b0-2b3c-7d4e-9f50-6b7c8d9e0f12"

// The account of a wallet is opened, blocked and unblocked by the events of the wallet-service.
func TestWalletAccounts_FollowTheWallet(t *testing.T) {
	t.Parallel()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	repo := postgres.NewLedgerRepository()
	accounts := service.NewWalletAccounts(repo)
	ctx := context.Background()

	apply := func(event string) error {
		envelope, err := events.Parse(contracttest.Fixture(t, event, 1))
		require.NoError(t, err)

		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		if err := accounts.Apply(ctx, tx, envelope); err != nil {
			return err
		}

		return tx.Commit(ctx)
	}

	status := func() entity.AccountStatus {
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		account, err := repo.FindAccountForUpdate(ctx, tx, walletAccount)
		require.NoError(t, err)
		require.NotNil(t, account)

		return account.Status
	}

	// A block that outran the creation of the account waits for it
	err := apply("WalletBlocked")
	require.ErrorIs(t, err, service.ErrAccountNotOpenYet)
	assert.False(t, retry.IsPermanent(err))

	require.NoError(t, apply("WalletCreated"))
	require.NoError(t, apply("WalletCreated"), "An account that exists is kept")
	assert.Equal(t, entity.AccountActive, status())

	require.NoError(t, apply("WalletBlocked"))
	assert.Equal(t, entity.AccountBlocked, status(), "A blocked wallet receives no money: a transfer to it is reversed")

	require.NoError(t, apply("WalletUnblocked"))
	assert.Equal(t, entity.AccountActive, status())

	var balance int64
	require.NoError(t, pool.QueryRow(ctx, "SELECT balance FROM account_balances WHERE account_id = $1", walletAccount).Scan(&balance))
	assert.Zero(t, balance, "A new wallet holds nothing")
}
