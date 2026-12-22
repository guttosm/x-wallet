# ADR-0006: Messaging abstraction over franz-go, with manual offset commits

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

Services exchange events through Kafka (ADR-0003). Every consumer in the sagas changes money or saga state, so a message must never be confirmed to the broker before its effects are stored. The requirements are:

- services depend on a small contract, not on a Kafka client
- consumer groups, so replicas of a service share the work
- an offset is committed only after the message was processed
- the same code runs against the real broker in tests

## Decision

Define the contract in `pkg/messaging` and implement it with **franz-go** in `pkg/messaging/kafka`.

- `messaging.Publisher` and `messaging.Subscriber` work with a plain `Message` (topic, key, value, headers). The event envelope is built on top of it, it is not part of the contract.
- The publisher produces with acks from all in-sync replicas and idempotence, and returns only after the brokers confirmed the records. Messages with the same key keep their order.
- The subscriber joins a consumer group with auto-commit disabled. It polls a bounded batch and handles its partitions in parallel, at most 4 at once. The records of one partition go to the handler in order, one at a time. Then it commits the offsets of the records the handler accepted. Rebalances are blocked between the poll and the commit, so a member never commits a partition it no longer owns.
- When the handler returns an error its partition stops there and the others finish. The subscriber commits what succeeded, stops, and returns the error. The failed message is delivered again to the next member of the group.
- A group with no committed offset starts from the beginning of the topic.
- Topics are created explicitly (`kafka.EnsureTopics`), because the brokers do not create them on demand.

The result is **at-least-once** delivery: a message can be seen more than once, and is never skipped.

## Alternatives considered

- **segmentio/kafka-go.** Simpler API, but the reader commits by message without control over rebalances, and the project is less active. franz-go covers the full protocol (idempotent producer, transactions, admin API) in one client with no cgo.
- **confluent-kafka-go.** The reference client, but it wraps librdkafka and needs cgo, which complicates the static builds and the minimal images.
- **Watermill.** Already provides a publisher/subscriber abstraction and middlewares for retries and poison queues. Rejected because writing the outbox, the inbox and the retry policy is the point of this project.
- **Auto-commit.** Commits what was polled, not what was processed. A crash between the commit and the database transaction loses the message.
- **Retrying inside the subscriber.** Keeps a failing message from stopping the partition, but hides the policy inside the transport. Retries with backoff and the dead-letter topic are a wrapper around the handler (ADR-0009), so each consumer can classify its own errors.

## Consequences

- Consumers must be idempotent, since a message can be redelivered after a crash, a failed commit or a handler error. The inbox table is what makes that safe.
- A handler error stops the consumption of the service until something handles it. The handlers are wrapped by `retry.Handler` (ADR-0009), which retries temporary errors and dead-letters the ones that cannot be fixed. A handler used without it keeps the safe default for a ledger: a message that always fails blocks its partition.
- Blocking rebalances while a batch is processed means a slow handler can get the member removed from the group. A fetch is capped at 128 KiB per partition, a hundred events or so, and handlers are expected to be short database transactions.
- Partitions of a poll are processed side by side, so a handler must be safe for concurrent use. The next poll waits for the slowest of them. Throughput scales with partitions and replicas. See [docs/events.md](../events.md#order-and-parallelism).
- Integration tests start `apache/kafka`, the same image as the Compose stack, through Testcontainers.
