# ADR-0007: Transactional outbox with a polling relay

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

A service that changes its database and then publishes an event does two writes that cannot share a transaction. If it crashes between them, either the state changed and nobody was told, or an event announces something that was rolled back. In the transfer saga both cases lose or invent money. The requirements are:

- an event exists if and only if the state change it describes was committed
- events of the same aggregate reach the broker in the order they happened
- several replicas of a service can publish at the same time
- a broker outage delays events, it does not lose them or fail the requests that produce them

## Decision

Store the event in an `outbox` table in the same transaction as the aggregate, and publish it afterwards with a relay that polls the table. Both live in `pkg/outbox`.

**Writing.** `outbox.Add(ctx, tx, aggregateType, envelope)` takes the `pgx.Tx` that changes the aggregate, so an event cannot be stored outside a transaction. The row holds everything the relay needs to build the message without knowing the event:

| Column | Content | In the Kafka message |
|--------|---------|----------------------|
| `id` | `event_id` of the envelope | |
| `aggregate_type` | Kind of aggregate, e.g. `transfer` | Topic: `wallet.<aggregate_type>.events` |
| `aggregate_id` | `aggregate_id` of the envelope | Key |
| `event_type` | `type` of the envelope | |
| `payload` | The whole envelope, as JSON | Value |
| `headers` | `event_id` and `event_type` | Headers |
| `created_at` | `clock_timestamp()` at the insert | |
| `published_at` | Set by the relay | |

**Publishing.** Every service that publishes events runs a relay, started by `app.New`. In one transaction it locks a batch of up to 100 pending rows with `SELECT … FOR UPDATE SKIP LOCKED`, publishes them, and sets `published_at` on the ones the broker confirmed. When a batch publishes something it reads the next one right away. Otherwise it waits for a commit in its process that stored an event, which wakes it, and for 250 ms at most. The poll is the fallback for the events no commit in the process announced, such as the ones of a replica that died before it published them. See [docs/events.md](../events.md#publishing).

**Ordering.** A row is eligible only while no earlier pending row of the same aggregate exists. A batch therefore carries at most one event per aggregate, and while a replica holds that event the following ones are not eligible for anybody. `SKIP LOCKED` alone would let a second replica pick up the second event of an aggregate and publish it first.

`created_at` is the time of the insert, not of the start of the transaction (`now()`). Services lock the aggregate before changing it, so two transactions on the same aggregate insert their events in commit order.

**Partial failures.** `messaging.Publisher` reports which messages of a batch were not confirmed (`*messaging.PublishError`). The relay marks the rest. Without it, one event that cannot be published, to a topic that does not exist for instance, would make the relay publish its batch companions again on every attempt.

**Shutdown.** A batch that was already confirmed by the broker is marked even if the relay is being stopped, so a deploy does not publish the last batch twice.

**Lag.** The relay reports two OpenTelemetry gauges, read from the table when the metrics are collected: `outbox.pending` (events not published yet) and `outbox.lag` (age in seconds of the oldest one).

## Alternatives considered

- **Publish after commit.** No table and no relay, but a crash or a broker outage between the commit and the publish loses the event for good.
- **Publish inside the transaction.** A rollback after the publish leaves an event that never happened, and every request waits for the broker.
- **Change data capture (Debezium).** Reads the outbox from the write-ahead log, with lower latency and no polling. Rejected for now: it adds Kafka Connect and a connector to operate, and writing the relay is part of the point of this project. The table follows the Debezium outbox layout (`aggregate_type` routes to the topic, `aggregate_id` is the key), so moving to it later does not change the services.
- **`LISTEN`/`NOTIFY` to wake the relay.** Removes the polling delay, but notifications are lost while the relay is disconnected, so polling is still needed as a fallback. The service that stores an event also runs the relay, so a signal inside the process does the same and costs the database nothing.
- **Delete the row instead of marking it.** Keeps the table small, but loses the record of what was published and when, which is useful when following a saga. An hourly job deletes the old rows instead.
- **One relay elected as leader.** Makes ordering trivial, but needs leader election and leaves the throughput of a service bound to one replica.

## Consequences

- Delivery is **at-least-once**. An event is published again when the relay dies after the broker confirmed it and before `published_at` was committed, or when a confirmation is lost. Consumers must be idempotent (inbox).
- Order is kept within an aggregate, not across aggregates. Events of different aggregates can be published in a different order than they were committed.
- An event is published as soon as its commit wakes the relay. Only an event no commit in the process announced waits for the poll, up to 250 ms.
- An aggregate with many pending events drains one event per batch. Sagas produce a handful of events per aggregate, so this only shows after a long outage.
- The relay keeps a database transaction, and one pooled connection, open while it waits for the broker. The wait is bounded by the 30 s delivery timeout of the publisher.
- An event that can never be published blocks the following events of its aggregate, and is retried forever. It also slows down the other events of the service, since each batch waits for it to fail. Topics must exist before a service writes to them (`kafka.EnsureTopics`), and `outbox.lag` growing is the signal that something is stuck.
- While the broker is down the requests keep succeeding and the events pile up in the table. They are published when it is back, without any action.
- The gauges are recorded through the OpenTelemetry API. They are exported once a service installs a meter provider.
- Published rows are kept for 7 days, then an hourly job deletes them. The partial indexes only cover pending rows, so the relay does not slow down as the table grows.
