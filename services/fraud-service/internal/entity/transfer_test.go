package entity_test

import (
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const transferID = "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17"

func TestNewTransfer(t *testing.T) {
	t.Parallel()

	requestedAt := time.Date(2026, 12, 3, 14, 7, 31, 482913999, time.FixedZone("BRT", -3*60*60))

	transfer, err := entity.NewTransfer(transferID, "acc-001", 1500, "BRL", requestedAt)

	require.NoError(t, err)
	assert.Equal(t, transferID, transfer.ID)
	assert.Equal(t, "acc-001", transfer.AccountID)
	assert.EqualValues(t, 1500, transfer.Amount)
	assert.Equal(t, "BRL", transfer.Currency)

	// The time is kept in UTC, with the precision PostgreSQL stores
	assert.Equal(t, time.Date(2026, 12, 3, 17, 7, 31, 482913000, time.UTC), transfer.RequestedAt)
	assert.Equal(t, time.UTC, transfer.RequestedAt.Location())
}

func TestNewTransfer_InvalidData(t *testing.T) {
	t.Parallel()

	requestedAt := time.Date(2026, 12, 3, 14, 7, 31, 0, time.UTC)

	tests := []struct {
		name        string
		id          string
		accountID   string
		amount      int64
		currency    string
		requestedAt time.Time
		wantMessage string
	}{
		{"id that is not a UUID", "transfer-1", "acc-001", 1500, "BRL", requestedAt, "id must be a UUID"},
		{"no id", "", "acc-001", 1500, "BRL", requestedAt, "id must be a UUID"},
		{"no source account", transferID, "", 1500, "BRL", requestedAt, "source account is required"},
		{"zero amount", transferID, "acc-001", 0, "BRL", requestedAt, "amount must be greater than zero"},
		{"negative amount", transferID, "acc-001", -1, "BRL", requestedAt, "amount must be greater than zero"},
		{"lowercase currency", transferID, "acc-001", 1500, "brl", requestedAt, "currency must be an ISO 4217 code"},
		{"currency that is not a code", transferID, "acc-001", 1500, "REAL", requestedAt, "currency must be an ISO 4217 code"},
		{"no currency", transferID, "acc-001", 1500, "", requestedAt, "currency must be an ISO 4217 code"},
		{"no time", transferID, "acc-001", 1500, "BRL", time.Time{}, "the time of the request is required"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer, err := entity.NewTransfer(tt.id, tt.accountID, tt.amount, tt.currency, tt.requestedAt)

			require.ErrorIs(t, err, entity.ErrInvalidTransfer)
			assert.Contains(t, err.Error(), tt.wantMessage)
			assert.Nil(t, transfer)
		})
	}
}

// The day of the daily limit is the UTC day, wherever the request came from.
func TestTransfer_Day(t *testing.T) {
	t.Parallel()

	brt := time.FixedZone("BRT", -3*60*60)

	tests := []struct {
		name        string
		requestedAt time.Time
		want        time.Time
	}{
		{
			name:        "middle of the day",
			requestedAt: time.Date(2026, 12, 3, 14, 7, 31, 0, time.UTC),
			want:        time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC),
		},
		{
			name:        "first moment of the day",
			requestedAt: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC),
			want:        time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC),
		},
		{
			name:        "last moment of the day",
			requestedAt: time.Date(2026, 12, 3, 23, 59, 59, 999999000, time.UTC),
			want:        time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC),
		},
		{
			name:        "evening in Brazil is already the next day in UTC",
			requestedAt: time.Date(2026, 12, 3, 22, 30, 0, 0, brt),
			want:        time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC),
		},
		{
			name:        "last day of the year",
			requestedAt: time.Date(2026, 12, 31, 23, 59, 59, 0, time.UTC),
			want:        time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer, err := entity.NewTransfer(transferID, "acc-001", 1500, "BRL", tt.requestedAt)
			require.NoError(t, err)

			assert.Equal(t, tt.want, transfer.Day())
		})
	}
}
