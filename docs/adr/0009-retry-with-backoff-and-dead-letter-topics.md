# ADR-0009: Retry with backoff and dead-letter topics around the handler

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

A consumer handler can fail for two kinds of reasons. Some are temporary: the database is restarting, a lock timed out, a dependency answered 503. Trying again soon works. Others come from the message: an account that does not exist, an amount that is not positive, a body that is not an event. Trying again never works, and because the subscriber commits offsets in order (ADR-0006) a message that fails forever stops its partition, and with it every message behind it. The requirements are:

- temporary failures are retried, without hammering a dependency that is struggling
- permanent failures do not block the partition, and do not lose the message
- whoever operates the system can see what failed, why, and can replay it
- the policy lives with the handler, so each consumer decides what is permanent for it

## Decision

`pkg/retry` wraps a `messaging.Handler`, as ADR-0006 anticipated. The subscriber stays unaware of it.

```go
handler, err := retry.Handler(inbox.Handler(pool, group, apply), publisher, retry.DefaultPolicy())
err = subscriber.Subscribe(ctx, handler)
```

**Classification.** An error is temporary unless it is permanent. A handler marks an error with `retry.Permanent(err)`. The package also treats `events.ErrInvalidEnvelope` and `events.ErrPayloadMismatch` as permanent, since a message that is not a valid event will not become one.

**Retries.** A temporary error is retried after a delay that grows exponentially from `InitialBackoff` by `Multiplier`, capped at `MaxBackoff`, with jitter: the delay is a random value between half of the computed wait and all of it. The default is five attempts waiting about 0.5 s, 1 s, 2 s and 4 s, so at most 7.5 s per message.

**Dead letters.** When an error is permanent, or the attempts run out, the message is published to `<topic>.dlq`. It keeps its key, body and headers, and gets:

| Header | Content |
|--------|---------|
| `dlq_original_topic` | The topic it was consumed from |
| `dlq_error` | The error text, cut at 1 KiB |
| `dlq_reason` | `permanent` or `retries_exhausted` |
| `dlq_attempts` | How many times the handler ran |
| `dlq_failed_at` | RFC 3339, UTC |

After a successful publish the handler returns nil, so the subscriber commits the offset and goes on. If the publish fails the handler returns an error and the offset stays uncommitted, so a message is never skipped without being in the dead-letter topic.

**Shutdown.** If the context is cancelled the handler returns the last error without retrying or dead-lettering. The message is not committed and is delivered again.

**Placement.** The retry handler wraps the inbox handler (ADR-0008). Each attempt is its own transaction, a failed one leaves nothing behind, and a message dead-lettered after failing is not recorded as processed, so replaying it from the dead-letter topic works.

## Alternatives considered

- **Retry inside the subscriber.** One place for every consumer, but the transport decides what is permanent. The ledger and a notification consumer do not agree on that.
- **Retry topics (`.retry-5s`, `.retry-1m`) instead of sleeping.** Does not hold the partition while waiting, and survives a restart. It also reorders messages across the retry topic and the main one, which matters for a ledger, and needs several topics and consumers per topic. A blocking retry costs at most seconds and keeps the order.
- **Retry forever.** Never loses ordering, but a bug in a handler stops the partition for good. Operators would have to notice and deploy a fix before anything moves.
- **Dead-letter only permanent errors, stop on exhausted retries.** Keeps order on outages, but one dependency that is down longer than the retry window stops the consumer anyway, and the service has to be restarted to recover. Rejected for the same reason as retrying forever, with the policy hidden in the restart.
- **Skip bad messages with a log.** Loses the message.

## Consequences

- **Order is not guaranteed after a dead letter.** Later messages are handled while the dead one waits in the DLQ. If `AccountCredited` is dead-lettered, `TransferCompleted` can still arrive. Handlers of a saga have to tolerate events that arrive late or not at all, and a dead letter is an alarm for someone to look at, not a normal path.
- **An outage longer than the retry window dead-letters events.** With the default policy that is about 7.5 s per message. They are replayed once the cause is fixed, and the inbox makes the replay safe. A longer window means a longer time with the group blocked.
- **The retry runs inside the handler call.** The consumer group cannot rebalance while the subscriber processes a batch (ADR-0006), and the default rebalance timeout is 60 s. A message that waits 7.5 s delays the messages after it in its partition, and the next poll. Policies must keep the total wait of a message far below the timeout.
- **Dead-letter topics must exist.** Topics are not created on demand, so the service creates `<topic>.dlq` next to the topic it consumes, with `kafka.EnsureTopics`.
- **A dead-letter topic is not consumed by anything yet.** Its size is a metric to watch and an alert, and replay is a manual operation for now.
- **The original partition and offset are not in the headers.** The messaging contract does not expose them. The key, the event ID and the topic are enough to find the event.
- A dead letter is published through the same publisher as the service's events, and is not part of a database transaction. That is intentional: the failed attempt was rolled back, and the dead letter says it was given up on.
