package entity_test

import (
	"strings"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noon is the moment the accounts of these tests are opened.
var noon = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

func TestNewAccount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		id          string
		accountType entity.AccountType
		currency    string
	}{
		{"a customer account", "acc-customer", entity.AccountCustomer, "BRL"},
		{"a system account", "transit", entity.AccountSystem, "BRL"},
		{"an id at the limit", strings.Repeat("a", 64), entity.AccountCustomer, "USD"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			account, err := entity.NewAccount(tt.id, tt.accountType, tt.currency, noon)
			require.NoError(t, err)

			assert.Equal(t, tt.id, account.ID)
			assert.Equal(t, tt.accountType, account.Type)
			assert.Equal(t, tt.currency, account.Currency)
			assert.Equal(t, entity.AccountActive, account.Status, "An account opens ACTIVE")
			assert.True(t, account.CreatedAt.Equal(noon))
			assert.Equal(t, time.UTC, account.CreatedAt.Location())
		})
	}
}

func TestNewAccount_TimesAreUTC(t *testing.T) {
	t.Parallel()

	account, err := entity.NewAccount("acc-zone", entity.AccountCustomer, "BRL",
		noon.In(time.FixedZone("BRT", -3*60*60)))
	require.NoError(t, err)

	assert.Equal(t, time.UTC, account.CreatedAt.Location())
	assert.True(t, account.CreatedAt.Equal(noon))
}

func TestNewAccount_Invalid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		id          string
		accountType entity.AccountType
		currency    string
		wantMessage string
	}{
		{"no id", "", entity.AccountCustomer, "BRL", "account id must have 1 to 64 characters"},
		{"an id past the limit", strings.Repeat("a", 65), entity.AccountCustomer, "BRL", "account id must have 1 to 64 characters"},
		{"a type that does not exist", "acc-1", "SPECIAL", "BRL", "account type must be CUSTOMER or SYSTEM"},
		{"no type", "acc-1", "", "BRL", "account type must be CUSTOMER or SYSTEM"},
		{"a currency in lowercase", "acc-1", entity.AccountCustomer, "brl", "currency must be an ISO 4217 code"},
		{"a currency of two letters", "acc-1", entity.AccountCustomer, "BR", "currency must be an ISO 4217 code"},
		{"a currency of four letters", "acc-1", entity.AccountCustomer, "BRLL", "currency must be an ISO 4217 code"},
		{"no currency", "acc-1", entity.AccountCustomer, "", "currency must be an ISO 4217 code"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			account, err := entity.NewAccount(tt.id, tt.accountType, tt.currency, noon)

			require.ErrorIs(t, err, entity.ErrInvalidAccount)
			assert.Contains(t, err.Error(), tt.wantMessage)
			assert.Nil(t, account)
		})
	}
}

// There is one transit account per currency, since accounts are single-currency, and it is
// named after it, so the first debit in a currency knows which account to open.
func TestNewTransitAccount(t *testing.T) {
	t.Parallel()

	account, err := entity.NewTransitAccount("BRL", noon)
	require.NoError(t, err)

	assert.Equal(t, "transit:BRL", account.ID)
	assert.Equal(t, entity.TransitAccountID("BRL"), account.ID)
	assert.Equal(t, entity.AccountSystem, account.Type, "The transit account holds nobody's money")
	assert.True(t, account.MayGoNegative(), "So its balance is not checked")
	assert.Equal(t, entity.AccountActive, account.Status)
	assert.Equal(t, "BRL", account.Currency)

	_, err = entity.NewTransitAccount("real", noon)
	require.ErrorIs(t, err, entity.ErrInvalidAccount, "The currency rules apply to it as to any account")
}

func TestAccount_Block(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		status entity.AccountStatus
	}{
		{"an active account becomes blocked", entity.AccountActive},
		{"a blocked account stays blocked", entity.AccountBlocked},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			account, err := entity.NewAccount("acc-block", entity.AccountCustomer, "BRL", noon)
			require.NoError(t, err)
			account.Status = tt.status

			account.Block()

			assert.Equal(t, entity.AccountBlocked, account.Status)
			assert.Equal(t, "destination account is blocked", account.CreditRefusal("BRL"))
			assert.Equal(t, entity.RefusalAccountBlocked, account.Refusal("BRL"))
		})
	}
}

func TestAccount_MayGoNegative(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		accountType entity.AccountType
		want        bool
	}{
		{"a customer account is never overdrawn", entity.AccountCustomer, false},
		{"a system account is the other side of money entering or leaving", entity.AccountSystem, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			account, err := entity.NewAccount("acc-sign", tt.accountType, "BRL", noon)
			require.NoError(t, err)

			assert.Equal(t, tt.want, account.MayGoNegative())
		})
	}
}

func TestAccount_Refusals(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		status     entity.AccountStatus
		currency   string
		wantCode   entity.Refusal
		wantCredit string
	}{
		{
			name:     "an active account in the currency of the transfer refuses nothing",
			status:   entity.AccountActive,
			currency: "BRL",
		},
		{
			name:       "a blocked account moves no money either way",
			status:     entity.AccountBlocked,
			currency:   "BRL",
			wantCode:   entity.RefusalAccountBlocked,
			wantCredit: "destination account is blocked",
		},
		{
			name:       "an account in another currency cannot hold the amount",
			status:     entity.AccountActive,
			currency:   "USD",
			wantCode:   entity.RefusalCurrencyMismatch,
			wantCredit: "destination account does not hold BRL",
		},
		{
			// The status is looked at first: nothing about a blocked account is told beyond that
			name:       "a blocked account in another currency says only that it is blocked",
			status:     entity.AccountBlocked,
			currency:   "USD",
			wantCode:   entity.RefusalAccountBlocked,
			wantCredit: "destination account is blocked",
		},
		{
			// Anything but ACTIVE moves no money, so a status this code does not know fails closed
			name:       "an account in a status that does not exist moves no money",
			status:     "FROZEN",
			currency:   "BRL",
			wantCode:   entity.RefusalAccountBlocked,
			wantCredit: "destination account is blocked",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			account, err := entity.NewAccount("acc-gate", entity.AccountCustomer, tt.currency, noon)
			require.NoError(t, err)
			account.Status = tt.status

			assert.Equal(t, tt.wantCode, account.Refusal("BRL"))
			assert.Equal(t, tt.wantCredit, account.CreditRefusal("BRL"))
		})
	}
}
