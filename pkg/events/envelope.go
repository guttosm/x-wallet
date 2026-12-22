// Package events defines the envelope that wraps every event exchanged between services.
package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

var (
	// ErrInvalidEnvelope is returned when an envelope is missing a required field or carries a malformed one.
	ErrInvalidEnvelope = errors.New("invalid event envelope")

	// ErrPayloadMismatch is returned when a payload is decoded into a message of another type or version.
	ErrPayloadMismatch = errors.New("event payload mismatch")
)

var (
	// Proto field names (snake_case) are used as JSON keys, matching the envelope.
	marshalOptions = protojson.MarshalOptions{UseProtoNames: true}

	// Unknown fields are ignored so a consumer keeps working when a producer adds a field.
	unmarshalOptions = protojson.UnmarshalOptions{DiscardUnknown: true}
)

// Envelope is the standard wrapper of every event published to the broker.
type Envelope struct {
	// Unique identifier of the event (UUID v7). Consumers deduplicate on it.
	EventID string `json:"event_id"`
	// Name of the event, e.g. TransferRequested. It is the name of the payload message.
	Type string `json:"type"`
	// Major version of the payload schema, taken from its package (v1 → 1).
	Version int `json:"version"`
	// Identifier of the aggregate the event is about. Used as the partition key.
	AggregateID string `json:"aggregate_id"`
	// Identifier of the request that started the flow. Identical in every event of that flow.
	CorrelationID string `json:"correlation_id"`
	// EventID of the event that caused this one. Empty when a request caused it.
	CausationID string `json:"causation_id,omitempty"`
	// Identifier of the saga instance the event belongs to. Empty outside a saga.
	SagaID string `json:"saga_id,omitempty"`
	// When the fact happened, in UTC.
	OccurredAt time.Time `json:"occurred_at"`
	// The event data, as the proto3 JSON encoding of the payload message.
	Payload json.RawMessage `json:"payload"`
}

// Metadata holds the envelope fields that the publisher has to provide.
type Metadata struct {
	// Identifier of the aggregate the event is about.
	AggregateID string
	// Identifier of the request that started the flow.
	CorrelationID string
	// EventID of the event being reacted to (optional).
	CausationID string
	// Identifier of the saga instance (optional).
	SagaID string
}

// New creates an envelope for the given payload.
//
//   - Generates a UUID v7 as EventID, so identifiers sort by creation time.
//   - Sets OccurredAt to the current time in UTC.
//   - Encodes the payload as proto3 JSON.
//   - payload: the event data. Its message name and package version become Type and Version.
//
// It fails if the payload cannot be described or encoded, or if the metadata is incomplete.
func New(meta Metadata, payload proto.Message) (*Envelope, error) {
	eventType, version, err := describe(payload)
	if err != nil {
		return nil, err
	}

	eventID, err := uuid.NewV7()
	if err != nil {
		return nil, err
	}

	body, err := marshalOptions.Marshal(payload)
	if err != nil {
		return nil, err
	}

	envelope := &Envelope{
		EventID:       eventID.String(),
		Type:          eventType,
		Version:       version,
		AggregateID:   meta.AggregateID,
		CorrelationID: meta.CorrelationID,
		CausationID:   meta.CausationID,
		SagaID:        meta.SagaID,
		OccurredAt:    time.Now().UTC(),
		Payload:       body,
	}

	if err := envelope.Validate(); err != nil {
		return nil, err
	}

	return envelope, nil
}

// Parse decodes and validates an envelope received from the broker.
//
// The error is ErrInvalidEnvelope if the document is not valid JSON or fails validation. The error of
// the decoder is wrapped too: it may quote the document, and logger.Cause knows how to clean it.
func Parse(data []byte) (*Envelope, error) {
	var envelope Envelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidEnvelope, err)
	}

	if err := envelope.Validate(); err != nil {
		return nil, err
	}

	return &envelope, nil
}

// Validate checks that the envelope has every required field.
//
// The error is ErrInvalidEnvelope describing the first problem found, or nil.
func (e *Envelope) Validate() error {
	switch {
	case uuid.Validate(e.EventID) != nil:
		return invalid("event_id must be a UUID")
	case e.Type == "":
		return invalid("type is required")
	case e.Version < 1:
		return invalid("version must be 1 or greater")
	case e.AggregateID == "":
		return invalid("aggregate_id is required")
	case e.CorrelationID == "":
		return invalid("correlation_id is required")
	case e.OccurredAt.IsZero():
		return invalid("occurred_at is required")
	case !isJSONObject(e.Payload):
		return invalid("payload must be a JSON object")
	}

	return nil
}

// DecodePayload decodes the payload into the given message.
//
//   - msg: the destination. Its message name and package version must match Type and Version.
//
// The error is ErrPayloadMismatch if msg is not the message the envelope carries, or a decoding
// error.
func (e *Envelope) DecodePayload(msg proto.Message) error {
	eventType, version, err := describe(msg)
	if err != nil {
		return err
	}

	if eventType != e.Type || version != e.Version {
		return fmt.Errorf("%w: envelope carries %s v%d, not %s v%d", ErrPayloadMismatch, e.Type, e.Version, eventType, version)
	}

	return unmarshalOptions.Unmarshal(e.Payload, msg)
}

// Next returns the metadata of an event published as a reaction to this one.
func (e *Envelope) Next(aggregateID string) Metadata {
	return Metadata{
		AggregateID:   aggregateID,
		CorrelationID: e.CorrelationID,
		CausationID:   e.EventID,
		SagaID:        e.SagaID,
	}
}

// TypeOf returns the event type of a payload message: the name an envelope carries it under.
//
//   - The type is the name of the message in its schema: wallet.transfer.v1.TransferRequested is
//     TransferRequested. It is what New writes in Envelope.Type.
//   - Consumers use it to tell the events they handle apart, instead of writing the names by hand:
//     a name that follows the schema cannot be mistyped, and is found when the message is renamed.
//   - msg: the payload message, e.g. &transferv1.TransferRequested{}. Its fields are not read.
//
// It returns the event type, or an empty string if msg is nil.
func TypeOf(msg proto.Message) string {
	if msg == nil {
		return ""
	}

	return string(msg.ProtoReflect().Descriptor().Name())
}

// describe returns the event type and schema version of a payload message:
// wallet.transfer.v1.TransferRequested is TransferRequested, version 1.
func describe(msg proto.Message) (string, int, error) {
	if msg == nil {
		return "", 0, invalid("payload is required")
	}

	descriptor := msg.ProtoReflect().Descriptor()
	pkg := string(descriptor.ParentFile().Package())
	suffix := pkg[strings.LastIndex(pkg, ".")+1:]

	version, err := strconv.Atoi(strings.TrimPrefix(suffix, "v"))
	if !strings.HasPrefix(suffix, "v") || err != nil || version < 1 {
		return "", 0, invalid("payload package " + pkg + " must end with a version, e.g. v1")
	}

	return TypeOf(msg), version, nil
}

func isJSONObject(data json.RawMessage) bool {
	var object map[string]json.RawMessage
	return json.Unmarshal(data, &object) == nil && object != nil
}

func invalid(reason string) error {
	return fmt.Errorf("%w: %s", ErrInvalidEnvelope, reason)
}
