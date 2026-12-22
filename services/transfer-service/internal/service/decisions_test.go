package service_test

import (
	"testing"

	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/stretchr/testify/assert"
)

func TestFailureCode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reason string
		status entity.TransferStatus
		want   string
	}{
		{reason: "transfer limit exceeded", status: entity.TransferRejected, want: "transfer_limit"},
		{reason: "daily limit exceeded", status: entity.TransferRejected, want: "daily_limit"},
		{reason: "too many transfers in a short period", status: entity.TransferRejected, want: "velocity"},
		{reason: "insufficient funds", status: entity.TransferRejected, want: "insufficient_funds"},
		{reason: "rejected by the fraud check", status: entity.TransferRejected, want: "fraud_rejected"},
		{reason: "a text of a later version", status: entity.TransferRejected, want: "fraud_rejected"},
		{reason: "destination account is blocked", status: entity.TransferCompensating, want: "account_blocked"},
		{reason: "destination account is blocked", status: entity.TransferReversed, want: "account_blocked"},
		{reason: "destination account not found", status: entity.TransferReversed, want: "account_not_found"},
		{reason: "destination account does not hold USD", status: entity.TransferReversed, want: "currency_mismatch"},
		{reason: "credit to the destination account failed", status: entity.TransferCompensating, want: "credit_failed"},
		{reason: "acc-001 is closed", status: entity.TransferReversed, want: "credit_failed"},
	}

	for _, tt := range tests {
		t.Run(string(tt.status)+" "+tt.reason, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, service.FailureCode(tt.status, tt.reason))
		})
	}
}
