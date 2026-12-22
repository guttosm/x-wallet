# ADR-0015: Fraud rules decided in PostgreSQL, at the time of the request

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

The fraud-service answers each `TransferRequested` with `FraudApproved` or `FraudRejected`. Two of its three rules depend on what the source account did before: how much it sent on the day, and how many transfers it made in the last minutes. The answer is only right if that history is right, and four things work against it:

- **Transfers of one account are checked concurrently.** Every event of the saga is keyed by `transfer_id`, so the transfers of an account are spread over the partitions of `wallet.transfer.events` and handled by different replicas at the same time. Two checks that read the same history both approve, and the account passes its limit.
- **They are not checked in the order they were requested.** Partitions are read independently, and a dead-lettered event may be replayed hours later.
- **Delivery is at-least-once.** A transfer that is counted on every delivery uses up a limit it never used.
- **They are not always checked when they were requested.** After an outage the service reads, in a few seconds, transfers that were requested over hours.

The store of the sliding window could be PostgreSQL or Redis.

## Decision

**The history lives in PostgreSQL, and is read and written in the transaction of the decision.**

```
fraud_decisions   one row per transfer: account, amount, currency, requested_at, status, rule, reason
daily_totals      one row per account, day and currency: what was approved
```

The decision, the total it adds to, the event in the outbox and the inbox record of the event that was handled commit together, or not at all ([ADR-0007](0007-transactional-outbox-with-polling-relay.md), [ADR-0008](0008-idempotent-consumers-with-inbox-table.md)). The sliding window is a count over `fraud_decisions`, served by a partial index on `(account_id, requested_at)` of the approved rows. No second store.

On top of that:

- **One check per account at a time.** The check starts with `pg_advisory_xact_lock` on a hash of the account. A second transaction for the same account waits until the first one ends, and then reads what it wrote. The lock belongs to the transaction, so it cannot be left behind by a crash.
- **A transfer is judged at the moment it was requested**, the `occurred_at` of `TransferRequested`, and not at the moment it is checked. The day it counts for and the window it falls in are those of the request.
- **The velocity window looks both ways.** A transfer requested at `t` is counted with the approved transfers requested in `(t − X, t + X)`. With transfers checked out of order, one that was requested later may already be approved, and looking only backwards would miss it. Among any transfers that share a period of `X`, the last one to be checked sees all the others, so no period of `X` ever holds more than `N` approved transfers, whatever the order.
- **Only approved transfers count**, for the day and for the window. A transfer that was refused moves no money.
- **A decision is final.** `transfer_id` is the primary key of `fraud_decisions`. A transfer that comes again, in an event the inbox has never seen, keeps its decision, and nothing is published twice.
- **A limit that is reached is not broken.** A transfer is rejected when it goes over. The comparison is written as `amount > limit − total`, which cannot overflow.

## Alternatives considered

- **Redis for the window and the totals** (a sorted set per account, or counters with a TTL). Fast, and what the rule would use at a much higher volume. It is a second store written outside the transaction: a crash between Redis and the commit leaves a transfer counted and never decided, or decided and never counted, and a redelivery counts it again unless Redis also keeps an idempotency record. It would bring back the dual write the outbox exists to remove, plus a component to run and monitor, to save a millisecond on an asynchronous step.
- **Key `TransferRequested` by source account**, so Kafka orders the transfers of an account and one consumer handles them. It breaks the rule that every event of the saga is keyed by its transfer, which the transfer projection relies on ([ADR-0014](0014-events-out-of-order-in-the-transfer-projection.md)), and it is not a guarantee: during a rebalance two consumers can hold the same partition for a moment. Correctness would depend on how the topic is partitioned.
- **`SELECT … FOR UPDATE` on the row of the day.** There is no row to lock for the first transfer of the day, and the velocity window has no row at all. The advisory lock covers both rules with one statement.
- **`SERIALIZABLE` transactions.** PostgreSQL would abort one of two conflicting checks, for the retry handler to run again. It works, and turns ordinary contention into retries with backoff: a burst of transfers from one account would spend its attempts and end in the dead-letter topic.
- **Judge at the time of the check.** The queries are simpler, since the window ends *now*. After an outage, transfers requested hours apart would be checked in the same second and rejected by the velocity rule, and a transfer requested at 23:59 would be charged to the next day.
- **Count every request in the window, approved or not.** A stricter rule, about attempts rather than transfers, that keeps someone who insists locked out. The criterion is a maximum number of *transfers*, and a refused one did not happen. It can be added as a rule of its own.

## Consequences

- **The limits hold exactly** under concurrency, redelivery and reordering. The tests run thirty concurrent transfers against a limit that fits ten, and fail without the lock.
- **Checks of one account are serialised.** The throughput of a single account is one transaction at a time, a few milliseconds each. Different accounts do not wait for each other, except when two of them hash to the same lock, which only costs the wait. A waiting check holds a connection, so the pool bounds how many can wait.
- **The window is cautious when events are out of order.** A transfer that arrives late can be refused because of transfers requested after it, even when it would have fit had it been checked in time. Checked in order, the rule is the usual sliding window.
- **The clock is the one of the transfer-service.** `occurred_at` is trusted, and a skew between its replicas moves the edges of the day and of the window by as much.
- **The day is the UTC day.** For an account in Brazil it turns at 21:00. A day in the time zone of the account needs the account to have one.
- **The daily total is what the fraud check approved, not what the ledger moved.** A transfer that is approved and then fails in the ledger, for lack of funds or a credit that is reversed, still uses up the day. It errs on the safe side. Giving the amount back means listening to `InsufficientFunds` and `DebitReversed`.
- **Limits are the same for every account and every currency**, and are read at startup. A change applies to the decisions taken after it. Lowering the daily limit below what an account already sent refuses the rest of its day.
- **`fraud_decisions` grows with every transfer.** It is also the record that makes a decision final, so rows can only be removed once the events that could bring a transfer back are gone from the topic.
