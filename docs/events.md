# Events

Services talk to each other through events published to Kafka. Every event has the same outer shape, the **envelope**, and a **payload** whose schema is defined in Protobuf.

- Envelope: [`pkg/events`](../pkg/events/envelope.go)
- Payload schemas: [`pkg/contracts/proto`](../pkg/contracts/proto)
- Generated Go code: [`pkg/contracts/gen`](../pkg/contracts/gen)

The reasoning behind these choices is in [ADR-0004](adr/0004-protobuf-event-schemas-with-json-encoding.md).

---

## Envelope

```json
{
  "event_id": "019ae2f4-8a61-7c3e-b0d5-4f6a1c9e2d37",
  "type": "TransferRequested",
  "version": 1,
  "aggregate_id": "019ae2f4-8a5f-7b12-9c44-d1e0a7b35f68",
  "correlation_id": "6f1c2a9e-3b7d-4e58-a0c1-9d2e4f6b8a13",
  "causation_id": "019ae2f4-8a60-7f0a-8e21-5b3c7d9f1a46",
  "saga_id": "019ae2f4-8a5f-7b12-9c44-d1e0a7b35f68",
  "occurred_at": "2026-12-22T14:07:31.482913Z",
  "payload": {
    "transfer_id": "019ae2f4-8a5f-7b12-9c44-d1e0a7b35f68",
    "source_account_id": "acc-001",
    "destination_account_id": "acc-002",
    "amount": "1500",
    "currency": "BRL"
  }
}
```

| Field            | Type              | Required | Meaning |
|------------------|-------------------|----------|---------|
| `event_id`       | string (UUID v7)  | yes      | Unique identifier of the event. Consumers deduplicate on it. UUID v7 starts with a timestamp, so identifiers sort by creation time and index well. |
| `type`           | string            | yes      | Name of the event in the past tense, e.g. `TransferRequested`. It is the name of the Protobuf message in `payload`. |
| `version`        | integer           | yes      | Major version of the payload schema. It is the version of the Protobuf package: `wallet.transfer.v1` is `1`. |
| `aggregate_id`   | string            | yes      | Identifier of the aggregate the event is about (a transfer, an account, a customer). Used as the Kafka message key, so events of one aggregate stay in order. |
| `correlation_id` | string            | yes      | Identifier of the request that started the flow. Copied unchanged to every event of that flow. |
| `causation_id`   | string            | no       | `event_id` of the event that caused this one. Absent on the first event of a flow, which is caused by a request. |
| `saga_id`        | string            | no       | Identifier of the saga instance. Absent on events published outside a saga. |
| `occurred_at`    | string (RFC 3339) | yes      | When the fact happened, in UTC. |
| `payload`        | object            | yes      | The event data, as the proto3 JSON encoding of the message named by `type`. |

### Following a flow

The three identifiers answer different questions:

- `correlation_id`: *which request does this belong to?* Find every event and log line of one user action.
- `causation_id`: *what triggered this?* Rebuild the chain of events, one hop at a time.
- `saga_id`: *which saga instance is this a step of?* Load the saga state when the event arrives.

`Envelope.Next` builds the metadata of a reaction, so a consumer cannot forget to propagate them:

```go
// in a consumer of TransferRequested (FraudApproved stands for any event published in reaction)
received, err := events.Parse(message.Value)

var requested transferv1.TransferRequested
err = received.DecodePayload(&requested)

// publish the reaction: same correlation_id and saga_id, causation_id = received.EventID
approved, err := events.New(received.Next(requested.GetTransferId()), &fraudv1.FraudApproved{ /* ... */ })
```

### Payload encoding

The payload is the [proto3 JSON](https://protobuf.dev/programming-guides/json/) encoding of the message, with two rules fixed in `pkg/events`:

- Keys are the Protobuf field names in `snake_case`, the same style as the envelope.
- 64-bit integers are JSON **strings** (`"amount": "1500"`). Money is always an integer amount of minor units (cents) and must never go through a floating-point JSON number.

Consumers ignore payload fields they do not know, which is what makes adding a field a compatible change.

---

## Publishing

A service never publishes an event directly. It stores it in its `outbox` table, in the same transaction as the state change, and a relay publishes it afterwards ([ADR-0007](adr/0007-transactional-outbox-with-polling-relay.md)):

```go
tx, err := pool.Begin(ctx)
// ... change the transfer using tx ...
err = outbox.Add(ctx, tx, "transfer", envelope)
err = tx.Commit(ctx)
```

The relay turns each row into a Kafka message:

| Part    | Content | Example |
|---------|---------|---------|
| Topic   | `wallet.<aggregate_type>.events`, one topic per kind of aggregate (`events.Topic`) | `wallet.transfer.events` |
| Key     | `aggregate_id`, so the events of one aggregate share a partition and keep their order | `019ae2f4-8a5f-7b12-9c44-d1e0a7b35f68` |
| Value   | The envelope, as JSON | |
| Headers | `event_id` and `event_type`, to identify the event without parsing the value | `event_type: TransferRequested` |

The commit of a transaction that stored an event wakes the relay of the same process, so the event does not wait for a poll. The relay also polls the outbox every 250 ms, for the events no commit in the process announced, such as the ones of a replica that died before it published them.

What consumers can rely on:

- **At-least-once.** An event is never lost, and can arrive more than once. Deduplicate on `event_id`.
- **Order within an aggregate.** Events with the same `aggregate_id` arrive in the order they were stored. There is no order between different aggregates.
- **A topic carries several event types.** Check `type` (or the `event_type` header) and skip the ones you do not handle.
- **The value is JSON, not bytes to compare.** The envelope is stored in a JSONB column, so the order of its keys and its whitespace change on the way. Always parse it with `events.Parse`.

Topics are not created on demand. The service that publishes to a topic creates it at startup, waiting for Kafka to be reachable, with `kafka.EnsureTopicsWithin`. The transfer-service does this for `wallet.transfer.events`, the fraud-service for `wallet.fraud.events` and the ledger-service for `wallet.ledger.events`. A service also makes sure the topics it reads exist, and their dead-letter topics, so it starts whatever the order the services come up in.

A new topic gets 6 partitions, which is also the most replicas of a service that can share its work. A topic that already exists keeps the partitions it has.

Published events are deleted from the outbox after 7 days, by a job every publishing service runs when it starts and then every hour. An event that was not published yet is never deleted.

---

## Consuming

Because delivery is at-least-once, a consumer must handle an event once however many times it arrives. `inbox.Handler` ([ADR-0008](adr/0008-idempotent-consumers-with-inbox-table.md)) does this for the consumer:

```go
handler := inbox.Handler(pool, "ledger-service.transfer-events",
    func(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
        // write the effects, and any event to publish with outbox.Add, using tx
        return nil
    })

err := subscriber.Subscribe(ctx, handler)
```

- The consumer name is the consumer group. Each consumer keeps its own record of what it handled.
- Write the effects with `tx`. The record that the event was handled commits with them, or not at all.
- A duplicate is skipped, and its log line has the outcome `duplicate`. The offset is committed, as for any handled message.
- When the function returns an error nothing is recorded, and the event is delivered again.
- The `correlation_id` and `saga_id` of the event are in `ctx`, so the logs of the handler carry them.
- The inbox remembers an event for 30 days, longer than the 7 days Kafka keeps messages by default. The hourly cleanup deletes older rows, so an event replayed by hand after that is not recognized as a duplicate.

### Order and parallelism

A consumer fetches up to 128 KiB of each partition at a time, a hundred events or so, and handles their partitions in parallel, at most 4 at once. Inside a partition the messages are handled in order, one after the other. So the handler must be safe for concurrent use, and events of different aggregates can be handled at the same time.

A message that is slow or being retried holds back its own partition. The other partitions finish what was fetched and then wait for it, because the next fetch starts only when every partition is done.

### When handling fails

Wrap the handler with `retry.Handler` ([ADR-0009](adr/0009-retry-with-backoff-and-dead-letter-topics.md)). It retries the failures that may pass, and sets aside the messages that cannot be handled, so they do not block the ones behind them:

```go
handler, err := retry.Handler(
    inbox.Handler(pool, "ledger-service.transfer-events", apply),
    publisher,
    retry.DefaultPolicy(),
)
```

- **Temporary errors** are the default. The handler is tried again after 0.5 s, 1 s, 2 s and 4 s, each with jitter, five attempts in all.
- **Permanent errors** skip the retries. Mark the ones that come from the message with `retry.Permanent(err)`, such as an unknown account or an amount that is not positive. A body that is not a valid event is permanent already.
- A message that gives up is published to `<topic>.dlq`, for example `wallet.transfer.events.dlq`, and the consumer moves on. Create that topic next to the one you consume, with `kafka.EnsureTopics`.
- If the dead-letter publish fails, the message is not committed and is delivered again.
- An event in a dead-letter topic is **not** handled. Later events of the same aggregate are, so a handler cannot assume the previous event happened.

A dead letter has the key, body and headers of the original message, plus:

| Header | Content | Example |
|--------|---------|---------|
| `dlq_original_topic` | Topic it was consumed from | `wallet.transfer.events` |
| `dlq_error` | Error text, cut at 1 KiB | `unknown account` |
| `dlq_reason` | `permanent` or `retries_exhausted` | `permanent` |
| `dlq_attempts` | Times the handler ran | `1` |
| `dlq_failed_at` | RFC 3339, UTC | `2026-12-22T21:40:12Z` |

---

## Schemas

One Protobuf package per publishing service and major version:

```
pkg/contracts/
├── buf.yaml                         # lint and breaking-change rules
├── buf.gen.yaml                     # code generation
├── proto/wallet/<domain>/v1/        # schemas, the source of truth
└── gen/wallet/<domain>/v1/          # generated Go code, committed
```

Each event is one message, named in the past tense, documented with who publishes it and when. Its name becomes the envelope `type` and its package version becomes the envelope `version`, so the two cannot drift apart.

### Adding or changing an event

1. Edit the `.proto` file under `pkg/contracts/proto`.
2. Run `make proto`. It formats and lints the schemas and regenerates `pkg/contracts/gen` (buf runs in Docker, nothing to install).
3. Add or update the example document in `pkg/events/contracttest/fixtures/<Event>.v<version>.json`. A new event with no example fails the tests.
4. Commit the `.proto` file, the generated code and the example together.

CI does not run buf. Before merging a change to a schema, run `make proto` and check it against `main` with `buf breaking`.

### Contract tests

Two checks keep producers and consumers honest, and they complement each other:

- **`buf breaking`** compares the schema with the one on `main`, and fails on a change that breaks a consumer: a field deleted without reserving its name and number, renamed, or given another type. The rules are `WIRE_JSON`, because events travel as JSON. It sees the schema, not the code.
- **`pkg/events/contracttest`** sees the documents. A producer's test passes what it publishes to `contracttest.Conforms`, which fails unless the envelope is valid and the payload matches the schema *exactly*: no field the schema lacks, proto names, 64-bit integers as strings, no zero values. A consumer's test feeds its handler `contracttest.Fixture(t, "TransferRequested", 1)`, the example every consumer must be able to handle.

```go
// producer
contracttest.Conforms(t, payloadStoredInTheOutbox)

// consumer
err := handler(ctx, messaging.Message{Value: contracttest.Fixture(t, "TransferRequested", 1)})
```

To try a schema change against the previous one without a commit, copy `pkg/contracts` before editing it, then compare (from the repository root):

```bash
cp -r pkg/contracts /tmp/before   # before editing the schema
docker run --rm -v "$PWD/pkg/contracts:/after" -v /tmp/before:/before -w / bufbuild/buf:1.75.0 breaking after --against before
```

Adding a field passes. Renaming one, changing its type or deleting it without `reserved` fails with exit code 100.

---

## Versioning and compatibility

Producers and consumers are deployed independently, and Kafka keeps old messages. A schema change must therefore keep working with both older code and older messages.

### Compatible changes (same version)

- Add a field with a new number and a new name. Old consumers ignore it, and new consumers reading an old message see the zero value, so **a new field must be optional in meaning**.
- Add a new event (a new message).

### Breaking changes (new version)

- Rename a field. The JSON key is the field name, so a rename is as breaking as a removal.
- Change the type or the number of a field.
- Remove a field that consumers read.
- Change what a field means (for example its unit), even if the type stays the same.

`buf breaking` runs with the `WIRE_JSON` rule set and rejects the first three. The last one cannot be detected by a tool and is caught in review.

A field that is no longer needed is not deleted. It stops being written and its number and name are `reserved`, so they are never reused with another meaning.

### Publishing a new major version

A breaking change goes into a new package, next to the old one:

```
proto/wallet/transfer/v1/events.proto   → wallet.transfer.v1.TransferRequested, "version": 1
proto/wallet/transfer/v2/events.proto   → wallet.transfer.v2.TransferRequested, "version": 2
```

1. Add the `v2` package. `v1` stays untouched.
2. Teach every consumer to handle both versions. `DecodePayload` returns `ErrPayloadMismatch` when the message does not match the envelope `type` and `version`, so a consumer picks the message by looking at those two fields first.
3. Switch the producer to `v2`.
4. Remove `v1` once no consumer handles it and no retained message uses it.

---

## Catalogue

Generated from [`pkg/events/catalogue`](../pkg/events/catalogue/catalogue.go) and the comments of the contracts, together with the AsyncAPI 3.0 document [`asyncapi.yaml`](asyncapi.yaml). A test fails when an event of the contracts is on no topic or these are out of date; write them again with `go test ./events/catalogue -update` in `pkg`.

<!-- catalogue:start (generated by go test ./events/catalogue -update in pkg) -->
| Event | Version | Topic | Published by | Consumed by | Meaning |
|-------|---------|-------|--------------|-------------|---------|
| [`TransferRequested`](../pkg/contracts/proto/wallet/transfer/v1/events.proto) | 1 | `wallet.transfer.events` | transfer-service | fraud-service, ledger-service | TransferRequested is published by the transfer-service when a transfer is accepted. It is the first event of the transfer saga. |
| [`TransferCompleted`](../pkg/contracts/proto/wallet/transfer/v1/events.proto) | 1 | `wallet.transfer.events` | transfer-service | notification-service | TransferCompleted is published by the transfer-service when a transfer reaches COMPLETED: the money is in the destination account. The notification-service tells both customers. |
| [`TransferReversed`](../pkg/contracts/proto/wallet/transfer/v1/events.proto) | 1 | `wallet.transfer.events` | transfer-service | notification-service | TransferReversed is published by the transfer-service when a transfer reaches REVERSED: the destination could not be credited and the source has its money back. The notification-service tells the customer who sent it. |
| [`FraudApproved`](../pkg/contracts/proto/wallet/fraud/v1/events.proto) | 1 | `wallet.fraud.events` | fraud-service | transfer-service, ledger-service | FraudApproved is published by the fraud-service when a transfer passes every rule. The ledger reacts by debiting the source account.  Like every event of the transfer saga it uses the transfer as its aggregate, so its aggregate_id and saga_id are the transfer_id. |
| [`FraudRejected`](../pkg/contracts/proto/wallet/fraud/v1/events.proto) | 1 | `wallet.fraud.events` | fraud-service | transfer-service | FraudRejected is published by the fraud-service when a transfer breaks a rule. The transfer is rejected, and no money moves. |
| [`AccountDebited`](../pkg/contracts/proto/wallet/ledger/v1/events.proto) | 1 | `wallet.ledger.events` | ledger-service | transfer-service, ledger-service | AccountDebited is published when the ledger took the money out of the source account. The ledger reacts to it by crediting the destination account. |
| [`InsufficientFunds`](../pkg/contracts/proto/wallet/ledger/v1/events.proto) | 1 | `wallet.ledger.events` | ledger-service | transfer-service | InsufficientFunds is published when the source account cannot cover the transfer. Nothing was debited, and the transfer is rejected. |
| [`AccountCredited`](../pkg/contracts/proto/wallet/ledger/v1/events.proto) | 1 | `wallet.ledger.events` | ledger-service | transfer-service | AccountCredited is published when the ledger put the money in the destination account. It is the last event of a transfer that went well. |
| [`CreditFailed`](../pkg/contracts/proto/wallet/ledger/v1/events.proto) | 1 | `wallet.ledger.events` | ledger-service | transfer-service, ledger-service | CreditFailed is published when the destination account cannot receive the money, for example because it is blocked. The debit already happened, so the ledger reverses it. |
| [`DebitReversed`](../pkg/contracts/proto/wallet/ledger/v1/events.proto) | 1 | `wallet.ledger.events` | ledger-service | transfer-service | DebitReversed is published when the ledger gave the money back to the source account, after a credit that failed. It is the last event of a transfer that was reversed. |
| [`VerifyCustomer`](../pkg/contracts/proto/wallet/onboarding/v1/events.proto) | 1 | `wallet.onboarding.events` | onboarding-service | kyc-service | VerifyCustomer asks the kyc-service to check the documents of a customer. Answered by CustomerVerified or CustomerRejected (wallet.kyc.v1). |
| [`ProvisionIdentity`](../pkg/contracts/proto/wallet/onboarding/v1/events.proto) | 1 | `wallet.onboarding.events` | onboarding-service | identity-service | ProvisionIdentity asks the identity-service to create the login of the customer. Answered by IdentityProvisioned or IdentityProvisionFailed (wallet.identity.v1). |
| [`CreateWallet`](../pkg/contracts/proto/wallet/onboarding/v1/events.proto) | 1 | `wallet.onboarding.events` | onboarding-service | wallet-service | CreateWallet asks the wallet-service to open the wallet of the customer. Answered by WalletCreated or WalletCreationFailed (wallet.wallet.v1). |
| [`DeprovisionIdentity`](../pkg/contracts/proto/wallet/onboarding/v1/events.proto) | 1 | `wallet.onboarding.events` | onboarding-service | identity-service | DeprovisionIdentity asks the identity-service to undo ProvisionIdentity: the compensation of the identity step when a later step failed. Answered by IdentityDeprovisioned. |
| [`OnboardingCompleted`](../pkg/contracts/proto/wallet/onboarding/v1/events.proto) | 1 | `wallet.onboarding.events` | onboarding-service | notification-service | OnboardingCompleted is published when every step succeeded. It is the command of the last step, NOTIFY: the notification-service welcomes the customer, and nothing waits for an answer. |
| [`OnboardingRejected`](../pkg/contracts/proto/wallet/onboarding/v1/events.proto) | 1 | `wallet.onboarding.events` | onboarding-service | none yet | OnboardingRejected is published when the customer did not pass the KYC check. Nothing had to be undone. |
| [`OnboardingFailed`](../pkg/contracts/proto/wallet/onboarding/v1/events.proto) | 1 | `wallet.onboarding.events` | onboarding-service | none yet | OnboardingFailed is published when a step failed and every earlier step was undone. |
| [`CustomerVerified`](../pkg/contracts/proto/wallet/kyc/v1/events.proto) | 1 | `wallet.kyc.events` | kyc-service | onboarding-service | CustomerVerified says the documents of the customer passed the check. |
| [`CustomerRejected`](../pkg/contracts/proto/wallet/kyc/v1/events.proto) | 1 | `wallet.kyc.events` | kyc-service | onboarding-service | CustomerRejected says the customer did not pass the check. The onboarding is rejected. |
| [`IdentityProvisioned`](../pkg/contracts/proto/wallet/identity/v1/events.proto) | 1 | `wallet.identity.events` | identity-service | onboarding-service | IdentityProvisioned says the login of the customer exists, with the role customer. |
| [`IdentityProvisionFailed`](../pkg/contracts/proto/wallet/identity/v1/events.proto) | 1 | `wallet.identity.events` | identity-service | onboarding-service | IdentityProvisionFailed says the login could not be created, e.g. the e-mail is taken. |
| [`IdentityDeprovisioned`](../pkg/contracts/proto/wallet/identity/v1/events.proto) | 1 | `wallet.identity.events` | identity-service | onboarding-service | IdentityDeprovisioned says the login of an onboarding that failed was disabled, or never existed. |
| [`WalletCreated`](../pkg/contracts/proto/wallet/wallet/v1/events.proto) | 1 | `wallet.wallet.events` | wallet-service | onboarding-service, ledger-service, identity-service | WalletCreated says the wallet of a customer is open. |
| [`WalletCreationFailed`](../pkg/contracts/proto/wallet/wallet/v1/events.proto) | 1 | `wallet.wallet.events` | wallet-service | onboarding-service | WalletCreationFailed says the wallet could not be opened. The onboarding is undone. |
| [`WalletBlocked`](../pkg/contracts/proto/wallet/wallet/v1/events.proto) | 1 | `wallet.wallet.events` | wallet-service | ledger-service | WalletBlocked says an administrator blocked a wallet: its account receives no money until it is unblocked, so a transfer to it is reversed. |
| [`WalletUnblocked`](../pkg/contracts/proto/wallet/wallet/v1/events.proto) | 1 | `wallet.wallet.events` | wallet-service | ledger-service | WalletUnblocked says an administrator unblocked a wallet. |

| Topic | Key | Published by | Consumer groups |
|-------|-----|--------------|-----------------|
| `wallet.transfer.events` | transfer_id | transfer-service | `fraud-service.transfer-events`, `ledger-service.transfer-events`, `notification-service.events` |
| `wallet.fraud.events` | transfer_id | fraud-service | `transfer-service.saga-events`, `ledger-service.saga-events` |
| `wallet.ledger.events` | transfer_id | ledger-service | `transfer-service.saga-events`, `ledger-service.saga-events` |
| `wallet.onboarding.events` | onboarding_id | onboarding-service | `kyc-service.onboarding-commands`, `identity-service.events`, `wallet-service.onboarding-commands`, `notification-service.events` |
| `wallet.kyc.events` | onboarding_id | kyc-service | `onboarding-service.step-events` |
| `wallet.identity.events` | onboarding_id | identity-service | `onboarding-service.step-events` |
| `wallet.wallet.events` | onboarding_id for WalletCreated and WalletCreationFailed, wallet_id after | wallet-service | `onboarding-service.step-events`, `ledger-service.wallet-events`, `identity-service.events` |
<!-- catalogue:end -->

### Topics and keys of the transfer saga

Every event of the saga is about a transfer, so its `aggregate_id` and `saga_id` are the `transfer_id` and its message key is the `transfer_id`. The topic is the one of the service that publishes it:

The topics and their consumer groups are in the second table above.

Kafka keeps the order of the events of one transfer **within a topic**, not across topics. A consumer that reads two of them, as the transfer-service does, can see a ledger event before the fraud-service event that came earlier in the saga. It must not depend on that order ([ADR-0014](adr/0014-events-out-of-order-in-the-transfer-projection.md)).

The ledger-service reads its own topic: `AccountDebited` is what asks it for the credit, and `CreditFailed` for the reversal, so each step of the saga is caused by the event of the one before it ([ledger](ledger.md#steps)). It also reads `TransferRequested`, and moves no money for it. `FraudApproved` carries only the `transfer_id`, and the accounts and the amount of a transfer are in `TransferRequested` alone, so the ledger records them when the transfer is requested and has them when the debit is asked for. It does so in a consumer group of its own, for a `FraudApproved` that arrives first to be retried without holding back the event it waits for ([ledger](ledger.md#what-the-ledger-knows-about-a-transfer)).
