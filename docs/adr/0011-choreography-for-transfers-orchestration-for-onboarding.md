# ADR-0011: Choreography for transfers, orchestration for onboarding

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

The platform has two distributed transactions, and they do not look alike.

A **transfer** crosses three services (transfer, fraud, ledger) in a line: the request is accepted, the fraud check approves it, the ledger debits the source, the ledger credits the destination. Each step is a reaction to a fact that just happened. It takes milliseconds. It moves money, so it must not wait for anything that is not strictly needed. There is a single compensation: if the credit fails, the debit is reversed.

An **onboarding** crosses four services (kyc, identity, wallet, notification) and one of them is an external system (Keycloak). Steps can take seconds, or hours when a document check is manual. Each step can fail in its own way and each has its own compensation, applied in reverse order: a wallet that fails to open means the identity created before it must be removed. Someone has to be able to ask "where is this onboarding?", and to resume or cancel one that is stuck.

Both need the same guarantees: no step is lost, no step is applied twice, a failure leaves the system consistent.

## Decision

Use a **choreographed saga** for the transfer and an **orchestrated saga** for the onboarding, and build both on the same primitives.

**Transfer: choreography.** There is no coordinator. Each service listens for the events it cares about and publishes what it did:

```
TransferRequested → FraudApproved | FraudRejected
FraudApproved     → AccountDebited | InsufficientFunds
AccountDebited    → AccountCredited | CreditFailed
CreditFailed      → DebitReversed
```

The transfer-service also listens, only to record where its transfer is: the state machine in `entity.Transfer` is a projection of the events it sees ([docs/transfers.md](../transfers.md)). It does not decide what happens next. A stuck transfer is found by a timeout job, not by a coordinator.

**Onboarding: orchestration.** The onboarding-service owns the process. A `saga_instances` row holds the current step and its data, and a declarative list of steps says, for each one, the command to send, the event that means success, the event that means failure and the compensation. It sends commands, waits for the events, advances the state and the outbox event in one transaction, and walks the compensations backwards on failure. A per-step deadline resends the command or compensates, and an optimistic `version` column keeps two events from advancing the same saga at once. The engine does not know what an onboarding is, so another saga can use it.

**What both share.** Every step is an event written through the transactional outbox ([ADR-0007](0007-transactional-outbox-with-polling-relay.md)) and handled by an idempotent consumer ([ADR-0008](0008-idempotent-consumers-with-inbox-table.md)), with retries and dead letters ([ADR-0009](0009-retry-with-backoff-and-dead-letter-topics.md)). Every event of a flow carries the same `saga_id` and `correlation_id`, and a `causation_id` pointing at the event that triggered it, so either saga can be followed in the logs and in one trace.

## Alternatives considered

- **Orchestrate both.** One engine, one way to look at every flow. For the transfer it adds a coordinator between three services that already agree on a simple sequence, one more hop on the path of the money, and a component that must be up for any transfer to progress.
- **Choreograph both.** No coordinator anywhere. For the onboarding the process would exist only as the sum of the reactions of four services: no place to ask its state, to put a deadline, or to see that the compensations ran in the right order. Adding a step would mean changing the listeners of the services after it.
- **A workflow engine (Temporal, Camunda).** It would give durable timers, retries and visibility for free. It would also hide the mechanisms this project exists to show, and add a large piece of infrastructure to run.
- **Two-phase commit.** Not available across independent databases and Keycloak, and it holds locks across services for the duration of the slowest participant.

## Consequences

- **Two models to learn.** A reader meets the same primitives in two shapes. The cost is accepted because each shape fits its process, and showing the trade-off is part of the point.
- **The transfer flow lives in no single place.** Reading one service tells only its part. The event catalogue ([docs/events.md](../events.md)), the transfer diagram and the end-to-end trace are how it is read as a whole. Changing the flow means changing several services, which is why events are versioned and contract-tested.
- **Order is not guaranteed after a dead letter.** A transfer whose event was dead-lettered can see later events first ([ADR-0009](0009-retry-with-backoff-and-dead-letter-topics.md)). The state machine refuses moves that are out of order, and a handler that gets one must not apply it silently.
- **The orchestrator is a concentration of logic, not of failure.** Its state is in PostgreSQL, so it can restart and continue. A saga is only as available as the database of the onboarding-service.
- **Compensations must be idempotent** and are events like any other. The reversal of a debit is a new ledger entry, never an edit of the old one ([ADR-0012](0012-double-entry-ledger-with-derived-balances.md)).
- **A saga is eventually consistent.** Between the 202 of `POST /transfers` and the end of the saga the client sees `REQUESTED`, `FRAUD_APPROVED` or `DEBITED`, and polls `GET /transfers/{id}` for the outcome.
