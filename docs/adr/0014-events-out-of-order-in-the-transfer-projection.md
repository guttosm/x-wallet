# ADR-0014: Events that arrive out of order in the transfer projection

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

The transfer-service keeps the state of each transfer by listening to the events of the saga ([ADR-0011](0011-choreography-for-transfers-orchestration-for-onboarding.md)). Those events come from two services, through two topics:

```
wallet.fraud.events    FraudApproved, FraudRejected
wallet.ledger.events   AccountDebited, InsufficientFunds, AccountCredited, CreditFailed, DebitReversed
```

Kafka orders the messages of one partition. Within a topic, events keyed by `transfer_id` arrive in the order they were published. Across topics there is no order at all, and one subscriber reads both, from different partitions, in whatever order the fetches return.

The saga makes this a real case, not a theoretical one: `FraudApproved` is what makes the ledger debit, so `AccountDebited` is published after it. Both can still be read by the transfer-service in the opposite order, and a transfer in `REQUESTED` that receives `AccountDebited` has no valid transition to `DEBITED`.

The same happens with redelivery and with dead-lettered events that are replayed later ([ADR-0009](0009-retry-with-backoff-and-dead-letter-topics.md)).

## Decision

An event reports the state the transfer is in, and **proves the states that had to come before it**. `Transfer.Reach` moves the transfer to the reported state, passing through the ones in between, and each is recorded in the timeline.

- `AccountDebited` while `REQUESTED` takes the transfer through `FRAUD_APPROVED` to `DEBITED`.
- A `FraudApproved` that arrives after that finds the transfer already past it, and **changes nothing**. It is not an error, and it is still recorded as handled by the inbox.
- An event for the state the transfer is already in is also old news, which covers the same event delivered twice under different message IDs.
- An event whose state **cannot be reached** from the current one **contradicts** what the transfer went through: a debit for a transfer the fraud check rejected, a credit failure after the credit. The transfer is not touched, and the event is a permanent error, so it is dead-lettered for someone to look at.
- A state that needs a reason, `REJECTED` and `COMPENSATING`, is never passed through, since there is none to give. `DebitReversed` for a transfer that never saw `CreditFailed` is therefore a contradiction too. Both events come from the ledger, through one topic, and are ordered.

The transfer is locked with `SELECT … FOR UPDATE`, then read with its timeline in a second statement, so an event that waited for the lock sees the step the other one saved. It is written with a check of its `version`, so two replicas handling events of the same transfer at the same time apply them in turn.

## Alternatives considered

- **Retry until the earlier event arrives.** Treat an event that does not fit as a temporary error. The subscriber fetches again only when every partition of a poll is done ([ADR-0006](0006-messaging-abstraction-with-manual-commits.md)), so an earlier event that was not fetched yet waits behind the one being retried. It would be retried until the attempts run out and then dead-lettered, to make room for an event that was never lost.
- **One topic for the whole saga.** If every event of a transfer went to `wallet.transfer.events`, keyed by transfer, Kafka would order them. It would also make every service write to a topic it does not own, and make the transfer-service read everything its own services publish. Rejected: topics follow the publisher.
- **Buffer the early event and apply it when its predecessor arrives.** Correct, and it needs a table of parked events, a way to wake them and a timeout for those whose predecessor never comes. Much more than the problem needs, since the early event already proves its predecessor.
- **Ignore the early event.** The transfer would stay `REQUESTED` for as long as the approval takes to arrive, and forever if it never does.
- **Let the state machine accept any order.** Simple, and it throws away what the state machine is for: catching events that cannot all be true.

## Consequences

- **The timeline can say *when this service learned*, not *when it happened*.** A step inferred from a later event has the time of that event. The events themselves carry `occurred_at` and `causation_id`, and are the record of what happened.
- **A late event that would have carried information is dropped.** `FraudApproved` carries nothing but the transfer id, so nothing is lost. An event that carried data would need to be merged instead, and the rule would have to be revisited for it.
- **Contradictions are loud.** The transfer stays as it was, and the event goes to the dead-letter topic with the reason. They indicate a bug or a replay out of sequence, and are what the `DLQ > 0` alert is for.
- **The rule is local to this projection.** The ledger does not use it: its steps are driven by commands it validates against its own state under a lock ([ADR-0012](0012-double-entry-ledger-with-derived-balances.md)).
- **It depends on the shape of the saga.** The paths through the state machine are few and linear, so "the states in between" is unambiguous. A saga with parallel branches would need another rule.
