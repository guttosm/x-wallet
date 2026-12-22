package events_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

func newPayload() *transferv1.TransferRequested {
	return &transferv1.TransferRequested{
		TransferId:           "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90",
		SourceAccountId:      "acc-source",
		DestinationAccountId: "acc-destination",
		Amount:               1500,
		Currency:             "BRL",
	}
}

func newMetadata() events.Metadata {
	return events.Metadata{
		AggregateID:   "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90",
		CorrelationID: "req-123",
		SagaID:        "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90",
	}
}

func TestNew_FillsEnvelopeFromPayload(t *testing.T) {
	t.Parallel()

	envelope, err := events.New(newMetadata(), newPayload())
	require.NoError(t, err)

	eventID, err := uuid.Parse(envelope.EventID)
	require.NoError(t, err)
	assert.Equal(t, uuid.Version(7), eventID.Version())

	assert.Equal(t, "TransferRequested", envelope.Type)
	assert.Equal(t, 1, envelope.Version)
	assert.Equal(t, "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90", envelope.AggregateID)
	assert.Equal(t, "req-123", envelope.CorrelationID)
	assert.Empty(t, envelope.CausationID)
	assert.Equal(t, "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90", envelope.SagaID)
	assert.Equal(t, time.UTC, envelope.OccurredAt.Location())
	assert.WithinDuration(t, time.Now(), envelope.OccurredAt, 5*time.Second)
}

func TestNew_EventIDsSortByCreationTime(t *testing.T) {
	t.Parallel()

	first, err := events.New(newMetadata(), newPayload())
	require.NoError(t, err)
	second, err := events.New(newMetadata(), newPayload())
	require.NoError(t, err)

	assert.Less(t, first.EventID, second.EventID)
}

func TestNew_EncodesPayloadWithSnakeCaseAndStringInt64(t *testing.T) {
	t.Parallel()

	envelope, err := events.New(newMetadata(), newPayload())
	require.NoError(t, err)

	// proto3 JSON encodes int64 as a string, so cents never lose precision in a JSON parser
	assert.JSONEq(t, `{
		"transfer_id": "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90",
		"source_account_id": "acc-source",
		"destination_account_id": "acc-destination",
		"amount": "1500",
		"currency": "BRL"
	}`, string(envelope.Payload))
}

func TestNew_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		meta    events.Metadata
		payload proto.Message
	}{
		{name: "missing aggregate id", meta: events.Metadata{CorrelationID: "req-123"}, payload: newPayload()},
		{name: "missing correlation id", meta: events.Metadata{AggregateID: "agg-1"}, payload: newPayload()},
		{name: "nil payload", meta: newMetadata()},
		// google.protobuf.Empty lives in a package that does not end with a version
		{name: "payload package without version", meta: newMetadata(), payload: &emptypb.Empty{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			envelope, err := events.New(tt.meta, tt.payload)

			assert.ErrorIs(t, err, events.ErrInvalidEnvelope)
			assert.Nil(t, envelope)
		})
	}
}

func TestMarshalAndParse_RoundTrip(t *testing.T) {
	t.Parallel()

	original, err := events.New(newMetadata(), newPayload())
	require.NoError(t, err)

	data, err := json.Marshal(original)
	require.NoError(t, err)

	parsed, err := events.Parse(data)
	require.NoError(t, err)

	assert.Equal(t, original.EventID, parsed.EventID)
	assert.Equal(t, original.Type, parsed.Type)
	assert.Equal(t, original.Version, parsed.Version)
	assert.True(t, original.OccurredAt.Equal(parsed.OccurredAt))

	var payload transferv1.TransferRequested
	require.NoError(t, parsed.DecodePayload(&payload))
	assert.Equal(t, int64(1500), payload.GetAmount())
	assert.Equal(t, "BRL", payload.GetCurrency())
	assert.Equal(t, "acc-destination", payload.GetDestinationAccountId())
}

func TestMarshal_UsesSnakeCaseAndOmitsEmptyOptionals(t *testing.T) {
	t.Parallel()

	envelope, err := events.New(events.Metadata{AggregateID: "agg-1", CorrelationID: "req-123"}, newPayload())
	require.NoError(t, err)

	data, err := json.Marshal(envelope)
	require.NoError(t, err)

	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &fields))

	for _, key := range []string{"event_id", "type", "version", "aggregate_id", "correlation_id", "occurred_at", "payload"} {
		assert.Contains(t, fields, key)
	}
	assert.NotContains(t, fields, "causation_id")
	assert.NotContains(t, fields, "saga_id")
}

func TestParse_Invalid(t *testing.T) {
	t.Parallel()

	// Shared by the cases, which only read it: each one changes a copy
	valid := map[string]any{
		"event_id":       "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90",
		"type":           "TransferRequested",
		"version":        1,
		"aggregate_id":   "agg-1",
		"correlation_id": "req-123",
		"occurred_at":    "2026-12-03T12:00:00Z",
		"payload":        map[string]any{"amount": "1500"},
	}

	tests := []struct {
		name   string
		mutate func(fields map[string]any)
	}{
		{name: "event_id is not a UUID", mutate: func(f map[string]any) { f["event_id"] = "not-a-uuid" }},
		{name: "missing type", mutate: func(f map[string]any) { delete(f, "type") }},
		{name: "version zero", mutate: func(f map[string]any) { f["version"] = 0 }},
		{name: "missing aggregate_id", mutate: func(f map[string]any) { delete(f, "aggregate_id") }},
		{name: "missing correlation_id", mutate: func(f map[string]any) { delete(f, "correlation_id") }},
		{name: "missing occurred_at", mutate: func(f map[string]any) { delete(f, "occurred_at") }},
		{name: "missing payload", mutate: func(f map[string]any) { delete(f, "payload") }},
		{name: "null payload", mutate: func(f map[string]any) { f["payload"] = nil }},
		{name: "payload is not an object", mutate: func(f map[string]any) { f["payload"] = "text" }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fields := make(map[string]any, len(valid))
			for key, value := range valid {
				fields[key] = value
			}
			tt.mutate(fields)

			data, err := json.Marshal(fields)
			require.NoError(t, err)

			envelope, err := events.Parse(data)

			assert.ErrorIs(t, err, events.ErrInvalidEnvelope)
			assert.Nil(t, envelope)
		})
	}
}

func TestParse_MalformedJSON(t *testing.T) {
	t.Parallel()

	envelope, err := events.Parse([]byte(`{"event_id":`))

	assert.ErrorIs(t, err, events.ErrInvalidEnvelope)
	assert.Nil(t, envelope)
}

// The error of the decoder stays in the chain, where logger.Cause finds what it quotes.
func TestParse_ErrorIsCleanInTheLog(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		document string
		want     string
	}{
		{name: "a value of the wrong type", document: `{"version":817263549.5}`, want: "invalid event envelope: json: cannot unmarshal number at Envelope.version into int"},
		{name: "a text that is not a time", document: `{"occurred_at":"marker"}`, want: "invalid event envelope: parsing time [REDACTED]"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := events.Parse([]byte(tt.document))

			require.ErrorIs(t, err, events.ErrInvalidEnvelope)
			assert.Equal(t, tt.want, logger.Cause(err))
		})
	}
}

func TestDecodePayload_IgnoresUnknownFields(t *testing.T) {
	t.Parallel()

	// A newer producer added a field this consumer does not know about
	data := []byte(`{
		"event_id": "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90",
		"type": "TransferRequested",
		"version": 1,
		"aggregate_id": "agg-1",
		"correlation_id": "req-123",
		"occurred_at": "2026-12-03T12:00:00Z",
		"payload": {"amount": "1500", "currency": "BRL", "added_later": true}
	}`)

	envelope, err := events.Parse(data)
	require.NoError(t, err)

	var payload transferv1.TransferRequested
	require.NoError(t, envelope.DecodePayload(&payload))
	assert.Equal(t, int64(1500), payload.GetAmount())
}

func TestDecodePayload_Mismatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(envelope *events.Envelope)
	}{
		{name: "another type", mutate: func(e *events.Envelope) { e.Type = "FraudApproved" }},
		{name: "another version", mutate: func(e *events.Envelope) { e.Version = 2 }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			envelope, err := events.New(newMetadata(), newPayload())
			require.NoError(t, err)
			tt.mutate(envelope)

			var payload transferv1.TransferRequested
			err = envelope.DecodePayload(&payload)

			assert.ErrorIs(t, err, events.ErrPayloadMismatch)
		})
	}
}

func TestNext_KeepsFlowAndSetsCause(t *testing.T) {
	t.Parallel()

	envelope, err := events.New(newMetadata(), newPayload())
	require.NoError(t, err)

	next := envelope.Next("acc-source")

	assert.Equal(t, "acc-source", next.AggregateID)
	assert.Equal(t, envelope.CorrelationID, next.CorrelationID)
	assert.Equal(t, envelope.EventID, next.CausationID)
	assert.Equal(t, envelope.SagaID, next.SagaID)
}
