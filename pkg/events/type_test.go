package events_test

import (
	"testing"

	fraudv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/fraud/v1"
	ledgerv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/ledger/v1"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// The names are part of the contract between the services: they are what consumers dispatch on,
// and what is in every envelope already published. Renaming a message must fail here.
func TestTypeOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		message  proto.Message
		expected string
	}{
		{name: "transfer requested", message: &transferv1.TransferRequested{}, expected: "TransferRequested"},
		{name: "fraud approved", message: &fraudv1.FraudApproved{}, expected: "FraudApproved"},
		{name: "fraud rejected", message: &fraudv1.FraudRejected{}, expected: "FraudRejected"},
		{name: "account debited", message: &ledgerv1.AccountDebited{}, expected: "AccountDebited"},
		{name: "insufficient funds", message: &ledgerv1.InsufficientFunds{}, expected: "InsufficientFunds"},
		{name: "account credited", message: &ledgerv1.AccountCredited{}, expected: "AccountCredited"},
		{name: "credit failed", message: &ledgerv1.CreditFailed{}, expected: "CreditFailed"},
		{name: "debit reversed", message: &ledgerv1.DebitReversed{}, expected: "DebitReversed"},
		{name: "a message with its fields set", message: &fraudv1.FraudRejected{TransferId: "trf-1", Reason: "limit"}, expected: "FraudRejected"},
		{name: "no message", message: nil, expected: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.expected, events.TypeOf(tt.message))
		})
	}
}

// What a consumer compares against is what a producer writes.
func TestTypeOf_IsTheTypeOfTheEnvelope(t *testing.T) {
	t.Parallel()

	payload := &fraudv1.FraudApproved{TransferId: "trf-1"}

	envelope, err := events.New(events.Metadata{AggregateID: "trf-1", CorrelationID: "req-1"}, payload)
	require.NoError(t, err)

	assert.Equal(t, events.TypeOf(payload), envelope.Type)
}
