# Two sagas, one wallet: what I learned moving money between Go microservices

A transfer between two wallets looks like one database update. Split the wallet into services, each with its own database, and it becomes a distributed transaction: a fraud check, a debit, a credit, and a way back when the credit fails. I built [x-wallet](../README.md) to work through that problem in Go, end to end, with the parts that usually get skipped: duplicate messages, crashes between two writes, a service that never answers, and a customer who must not see someone else's balance.

This post is about the decisions that mattered and the bugs that taught me something.

## Two sagas, on purpose

The wallet has two distributed transactions, and they use the two styles of saga ([ADR-0011](adr/0011-choreography-for-transfers-orchestration-for-onboarding.md)):

- **Transfers are choreographed.** No coordinator: the transfer-service announces `TransferRequested`, the fraud-service answers, the ledger debits on `FraudApproved`, credits on its own `AccountDebited`, and reverses on its own `CreditFailed`. Three services, a fixed path, and each step is caused by the event of the one before.
- **Onboarding is orchestrated.** KYC, then a login in Keycloak, then a wallet, then a welcome e-mail, with compensations in reverse order. Four steps that may each fail, time out or need undoing. Here a central orchestrator with explicit state ([`pkg/saga`](../pkg/saga)) is far easier to reason about than events bouncing between five services.

Choreography is cheap until you need to answer "where is this onboarding, and what has been undone?". Then you want a table with the current step, the deadline and the history, which is what the orchestrator keeps.

## The money is safe only if every hop is

Four mechanisms carry all the weight, and each one exists because the one before is not enough:

1. **Transactional outbox** ([ADR-0007](adr/0007-transactional-outbox-with-polling-relay.md)). The event is written in the same transaction as the state change, and a relay publishes it. No "saved but not published", no "published but rolled back".
2. **Inbox** ([ADR-0008](adr/0008-idempotent-consumers-with-inbox-table.md)). Delivery is at-least-once, so every consumer records the `event_id` in the transaction of its effects. A duplicate finds its id and changes nothing.
3. **Retry with backoff, then a dead-letter topic** ([ADR-0009](adr/0009-retry-with-backoff-and-dead-letter-topics.md)). A poison message must not block its partition forever.
4. **A double-entry ledger** ([ADR-0012](adr/0012-double-entry-ledger-with-derived-balances.md)). Balances are derived from journal entries that always sum to zero. A reversal is a new entry, never an edit, and a reconciliation job checks the books.

The tests check exactly these properties: every event of a saga delivered twice, or out of order, must leave the database identical to a clean run ([testing.md](testing.md)).

## Bugs worth telling

**The admin guard that ran the handler first.** Authentication was a middleware; the role check wrapped it. In Gin, calling a middleware that calls `c.Next()` runs the rest of the chain inside it, so the handler of an admin route ran before the role was checked, and a customer could block a wallet. The response was a 403, which is why it hid so well. I found it testing live, fixed it so the guard authenticates without running the chain, and wrote a test that fails on the old code: the handler of a refused call must never run ([identity.md](identity.md#protecting-the-apis)).

**Kafka forgot every topic on restart.** The volume was mounted at `/var/lib/kafka/data`, but the image writes to `/tmp/kafka-logs` unless told otherwise. Every `docker compose up` that recreated the container silently wiped the topics. One environment variable, `KAFKA_LOG_DIRS`, and a comment so nobody removes it.

**`X Wallet <no-reply@…>` is not a sender.** The notification-service passed the display form of the address to SMTP `MAIL FROM`, which takes the bare address only. Mailpit answered `501`, every e-mail failed five times and ended `FAILED`, exactly as designed. The retry policy worked; the input was wrong ([notifications.md](notifications.md)).

**Keycloak 26.8 wants a scope for its own admin API.** The identity-service got 401s on every call until its client had the `kc-admin-api` scope by default ([identity.md](identity.md)).

## Never twice, for e-mails too

An e-mail cannot be taken back, so "at least once" is the wrong default. The notification-service queues the e-mail in the inbox transaction, unique per event and recipient, and the sender **claims** a batch and commits the claim before it sends. A crash in the middle leaves the e-mail `SENDING`, and nothing sends it again: one can be lost, none can be duplicated, and a gauge shows the ones stuck in between. Choosing which failure you accept is the actual design decision.

## Observability that follows a message across Kafka

Every service exports OpenTelemetry to the Datadog Agent. The trace context travels in the Kafka message headers, written by the outbox and read by the consumer, so one trace covers the HTTP request, the relay, and every consumer that reacts. Logs carry the trace id, and both sagas report `saga.started`, `saga.completed`, `saga.compensated` and `saga.duration`, side by side on one dashboard ([observability.md](observability.md)).

## What I would do differently

- Start with the contract test of every event (Protobuf schema plus a JSON fixture) on day one. It caught more than any other test, and it now also generates the [AsyncAPI document](asyncapi.yaml).
- Write the duplicate and reordering tests before the happy path. They shape the code; added later they only find the bugs.
- Keep the gateway thin. Envoy checks the token and rate-limits by the verified `sub`, but every service still checks ownership. The edge refuses early; it does not replace the check.
