package postgres_test

import (
	"context"
	"testing"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLedgerRepository_SaveAccountStatus(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	tests := []struct {
		name        string
		id          string
		accountType entity.AccountType
	}{
		{"a customer account", "acc-to-block", entity.AccountCustomer},
		{"a system account", "sys-to-block", entity.AccountSystem},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opened := env.createAccount(t, tt.id, tt.accountType, "BRL")
			untouched := env.createAccount(t, tt.id+"-other", tt.accountType, "BRL")

			env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
				account, err := env.repo.FindAccountForUpdate(ctx, tx, tt.id)
				require.NoError(t, err)
				require.NotNil(t, account)

				account.Block()

				require.NoError(t, env.repo.SaveAccountStatus(ctx, tx, account))
			})

			blocked := env.findAccount(t, tt.id)
			require.NotNil(t, blocked)
			assert.Equal(t, entity.AccountBlocked, blocked.Status)
			assert.Equal(t, opened.Type, blocked.Type, "Only the status changes")
			assert.Equal(t, opened.Currency, blocked.Currency)
			assert.True(t, blocked.CreatedAt.Equal(opened.CreatedAt))

			other := env.findAccount(t, untouched.ID)
			require.NotNil(t, other)
			assert.Equal(t, entity.AccountActive, other.Status, "Only the account that was saved changes")
		})
	}
}

func TestLedgerRepository_SaveAccountStatus_UnknownAccount(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	account, err := entity.NewAccount("acc-never-opened", entity.AccountCustomer, "BRL", noon)
	require.NoError(t, err)
	account.Block()

	ctx := context.Background()

	tx, err := env.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	err = env.repo.SaveAccountStatus(ctx, tx, account)
	require.Error(t, err, "A status is saved for an account that exists")
	assert.NotContains(t, err.Error(), "acc-never-opened", "The error ends up in the log, which names no account")
}
