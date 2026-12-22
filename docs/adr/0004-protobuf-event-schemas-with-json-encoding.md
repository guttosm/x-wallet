# ADR-0004: Protobuf event schemas with JSON encoding

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

Events are the only contract between services. That contract needs:

- one source of truth for the shape of every event, with code generated from it
- a tool that rejects incompatible changes before they are merged
- common metadata on every event, to deduplicate, trace and correlate it with a saga
- messages that a person can read in Kafka UI and in the outbox table while debugging a saga

## Decision

**Schemas are written in Protobuf and managed with buf.** They live in `pkg/contracts/proto`, one package per publishing service and major version (`wallet.transfer.v1`). The generated Go code is committed in `pkg/contracts/gen`, so building a service needs no code generation step. buf lints the schemas and checks every change against `main` with the `WIRE_JSON` rule set.

**Events are encoded as JSON, not as Protobuf binary.** The payload is the proto3 JSON encoding of the message, using the Protobuf field names as keys. Consumers ignore unknown fields.

**Every event is wrapped in the same envelope.** It is a plain Go struct in `pkg/events` with `event_id` (UUID v7), `type`, `version`, `aggregate_id`, `correlation_id`, `causation_id`, `saga_id`, `occurred_at` and `payload`. `type` and `version` are derived from the Protobuf message, so they cannot disagree with the payload.

**Versioning is by package.** Compatible changes keep the version. A breaking change is published as a new package (`v2`) next to the old one, and the envelope `version` tells consumers which one they received.

The envelope fields, the encoding rules and the compatibility rules are documented in [docs/events.md](../events.md).

## Alternatives considered

- **JSON Schema.** Keeps everything in JSON, but code generation for Go is weak and compatibility checking would have to be assembled from separate tools. With buf, lint, generation and breaking-change detection come from one tool.
- **Protobuf binary with a schema registry.** Smaller and faster messages, and compatibility enforced at publish time. Rejected because it adds a component to run and makes messages opaque in Kafka UI and in the outbox table, and message size is not a constraint here.
- **Avro.** The usual choice with the Confluent Schema Registry. Go support is weaker than for Protobuf and it has the same registry cost.
- **Envelope as a Protobuf message.** The payload would have to be a `google.protobuf.Any`, whose JSON form needs a type registry to decode, or an embedded string. A Go struct with a raw JSON payload is simpler and lets a consumer read `type` and `version` before choosing how to decode the rest.
- **CloudEvents.** A standard envelope with similar fields. Rejected to keep the saga fields (`saga_id`, `causation_id`) first class instead of extensions. The mapping is direct if interoperability is ever needed.

## Consequences

- With JSON, the field **name** is part of the contract. Renaming a field is a breaking change, which is why buf runs with `WIRE_JSON` and not only `WIRE`.
- 64-bit integers are encoded as JSON strings. Amounts in cents are safe from floating-point rounding, at the cost of consumers outside Go having to parse a string.
- JSON messages are larger than binary ones. Moving to binary later only changes the payload encoding in `pkg/events`, since the schemas already exist.
- Compatibility is checked with `buf breaking` before a merge, not by the broker. A producer that bypasses `pkg/events` can still publish anything.
- Generated code is committed and can go stale. `make proto` regenerates it, and a difference in `git diff` means it was stale.
