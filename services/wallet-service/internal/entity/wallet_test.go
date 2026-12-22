package entity_test

import (
	"strings"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/wallet-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var now = time.Date(2026, 12, 4, 15, 0, 0, 0, time.UTC)

const onboarding = "0194f3b0-1a2b-7c3d-8e4f-5a6b7c8d9e01"

func TestNewWallet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		onboardingID string
		userID       string
		currency     string
		wantErr      bool
	}{
		{name: "valid", onboardingID: onboarding, userID: "user-1", currency: "BRL"},
		{name: "not an onboarding", onboardingID: "onb-1", userID: "user-1", currency: "BRL", wantErr: true},
		{name: "no owner", onboardingID: onboarding, userID: " ", currency: "BRL", wantErr: true},
		{name: "not a currency", onboardingID: onboarding, userID: "user-1", currency: "real", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			wallet, err := entity.NewWallet(tt.onboardingID, tt.userID, tt.currency, now)

			if tt.wantErr {
				require.ErrorIs(t, err, entity.ErrInvalidWallet)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, entity.Active, wallet.Status)
			assert.Equal(t, "wal-"+wallet.ID, wallet.AccountID, "The account of the ledger is named after the wallet")
			assert.Equal(t, 1, wallet.Version)
		})
	}
}

func TestBlockAndUnblock(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		blocked    bool
		reason     string
		wantErr    bool
		wantChange bool
		wantReason string
	}{
		{name: "an active wallet is blocked", reason: " suspected fraud ", wantChange: true, wantReason: "suspected fraud"},
		{name: "a blocked wallet keeps its first reason", blocked: true, reason: "again", wantReason: "first"},
		{name: "a block needs a reason", reason: "  ", wantErr: true},
		{name: "a reason too long", reason: strings.Repeat("x", 501), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			wallet, err := entity.NewWallet(onboarding, "user-1", "BRL", now)
			require.NoError(t, err)

			if tt.blocked {
				_, err := wallet.Block("first", now)
				require.NoError(t, err)
			}

			changed, err := wallet.Block(tt.reason, now.Add(time.Minute))

			if tt.wantErr {
				require.ErrorIs(t, err, entity.ErrInvalidChange)
				assert.Equal(t, entity.Active, wallet.Status, "A refused block changes nothing")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantChange, changed)
			assert.Equal(t, entity.Blocked, wallet.Status)
			assert.Equal(t, tt.wantReason, wallet.BlockReason)

			assert.True(t, wallet.Unblock(now.Add(time.Hour)))
			assert.Equal(t, entity.Active, wallet.Status)
			assert.Empty(t, wallet.BlockReason)
			assert.False(t, wallet.Unblock(now.Add(time.Hour)), "Unblocking an active wallet changes nothing")
		})
	}
}
