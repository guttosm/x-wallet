package service_test

import (
	"testing"

	"github.com/guttosm/x-wallet/pkg/sagametrics"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/stretchr/testify/assert"
)

// Every state of a transfer either ends its saga with an outcome for the metrics, or does not end it.
func TestSagaOutcome(t *testing.T) {
	t.Parallel()

	tests := []struct {
		status    entity.TransferStatus
		want      sagametrics.Outcome
		wantEnded bool
	}{
		{entity.TransferCompleted, sagametrics.Completed, true},
		{entity.TransferReversed, sagametrics.Compensated, true},
		{entity.TransferRejected, sagametrics.Failed, true},
		{entity.TransferRequested, "", false},
		{entity.TransferFraudApproved, "", false},
		{entity.TransferDebited, "", false},
		{entity.TransferCompensating, "", false},
	}

	for _, tt := range tests {
		t.Run(string(tt.status), func(t *testing.T) {
			t.Parallel()

			outcome, ended := service.SagaOutcome(tt.status)

			assert.Equal(t, tt.wantEnded, ended)
			assert.Equal(t, tt.want, outcome)
			assert.Equal(t, tt.status.IsFinal(), ended, "A saga ends exactly in the final states")
		})
	}
}
