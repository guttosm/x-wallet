# ADR-0008: Idempotent consumers with an inbox table

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

Delivery is at-least-once (ADR-0006, ADR-0007): the relay can publish an event twice, and a consumer can see it again after a crash, a failed offset commit or a rebalance. Consumers in the sagas debit accounts, credit them and advance saga state, so handling an event twice must have the same result as handling it once. The requirements are:

- the effects of an event and the memory that it was handled commit together, or neither does
- two replicas handling the same event at the same time cannot both apply it
- a handler that fails leaves the event free to be tried again
- a duplicate is visible in the logs, not silent

## Decision

Every service that consumes events has a `processed_messages` table, with primary key `(consumer, event_id)`. `pkg/inbox` writes to it.

`inbox.Process(ctx, pool, consumer, eventID, fn)` opens a transaction and inserts `(consumer, event_id)` with `ON CONFLICT DO NOTHING`:

- **A row was inserted:** the event is new. `fn` runs with the same transaction, so its writes and the inbox row commit together. If `fn` fails the transaction rolls back and the inbox row disappears with it.
- **No row was inserted:** the event was handled before. `fn` does not run, the log line of the message has the outcome `duplicate`, with the consumer group and the `event_id`, and the message counts as handled, so its offset is committed.

`inbox.Handler(pool, consumer, fn)` adapts an event function to the `messaging.Handler` the subscriber expects. It parses the envelope, puts the `correlation_id` and `saga_id` of the event in the context, and calls `Process` with the `event_id` of the envelope.

**What identifies a consumer.** The `consumer` column is the name of the consumer group. Two consumers of the same event, such as the ledger and the fraud service reading `TransferRequested`, each keep their own row, so one never hides the event from the other. A service with two groups on the same table deduplicates each of them on its own.

**Concurrency.** The primary key does the locking. A second transaction inserting the same key waits for the first one: if it commits the insert does nothing and the event is a duplicate, if it rolls back the insert succeeds and the second transaction handles the event. No explicit lock is needed.

**Key.** The `event_id` is the UUID v7 the producer put in the envelope, the same value as the outbox row, so a republished event keeps its identity.

## Alternatives considered

- **Check, then insert, in two statements.** Two replicas can both see no row and both apply the effects. The unique insert makes the check and the claim a single step.
- **A `last_event_id` or offset on each aggregate.** Smaller than a table, but only detects the latest event, so a redelivery of an older one in the same aggregate is applied again. It also ties idempotency to the domain tables of every service.
- **Natural idempotency of each handler** (`UPDATE ... WHERE status = 'PENDING'`). Works for some state transitions, but not for a ledger entry, which must be inserted once. It leaves the guarantee to every handler, instead of one place.
- **Kafka transactions (exactly-once).** Covers Kafka to Kafka, not the write to the service database, which is where the effect is.
- **Redis `SET NX` with a TTL.** A second system, and the claim and the effects are no longer in one transaction.

## Consequences

- Handling is **effectively once**: the effects of an event are applied once, even if the message is delivered many times.
- An event whose handler failed is not recorded, so it is handled again on redelivery. `retry.Handler` (ADR-0009) wraps the inbox handler: it tries again with a backoff, and dead-letters the event when it gives up. A dead-lettered event is not recorded, so replaying it from the dead-letter topic works.
- A message that is not a valid envelope is an error and is not recorded. `retry.Handler` classifies it as permanent, so it goes to the dead-letter topic at the first attempt instead of stopping the consumer.
- Handlers should be short database transactions. The inbox row, and any lock the handler takes, are held until the commit, and a replica handling the same event waits for them.
- A duplicate still costs a transaction. Throughput does not change in the normal case, since the insert is part of the transaction the handler needs anyway.
- The table grows by one row per consumed event. A row is only needed while the broker can still redeliver the event, so an hourly job deletes the ones older than 30 days, longer than the 7 days Kafka keeps messages by default. A BRIN index on `processed_at` finds them.
- Effects must be written with the `pgx.Tx` the function receives. Writes made through the pool are outside the transaction and are not protected.
