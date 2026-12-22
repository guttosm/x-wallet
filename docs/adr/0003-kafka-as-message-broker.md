# ADR-0003: Kafka as the message broker

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

Both sagas rely on asynchronous messages between services. The broker has to provide:

- at-least-once delivery with consumer-controlled acknowledgement
- ordering per aggregate (all events of one transfer or one account in order)
- replay, to rebuild a consumer or reprocess after a bug fix
- independent consumer groups, so several services read the same event stream

## Decision

Use **Apache Kafka**, running locally as a single node in KRaft mode (no ZooKeeper).

- Ordering per aggregate comes from using the aggregate ID as the partition key.
- Automatic topic creation is disabled. Topics are part of the contract between services and are created explicitly.
- Delivery is at-least-once. Exactly-once effects are obtained with the transactional outbox on the producer side and idempotent consumers on the other, not with Kafka transactions.

## Alternatives considered

- **NATS JetStream.** Lighter to run and simpler to operate, with an excellent Go client. Rejected because Kafka is the de facto standard in payments, and its partitioned log maps directly onto per-aggregate ordering and replay.
- **Redpanda.** Kafka-compatible and much lighter locally. Since the client code would be identical, it remains a drop-in option if the local footprint becomes a problem.
- **RabbitMQ.** Good routing and per-message acknowledgement, but no replay of consumed messages on classic queues.

## Consequences

- Kafka is the heaviest container in the Compose stack and takes the longest to become healthy.
- Retries and dead-letter queues are not built in. The shared library implements them ([ADR-0009](0009-retry-with-backoff-and-dead-letter-topics.md)).
- Consumers must be idempotent, since rebalances and retries redeliver messages.
