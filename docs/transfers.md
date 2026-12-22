# Transfers

A transfer moves money from one account to another. The transfer-service accepts it and keeps its state, and the rest of the saga (fraud check, ledger debit, ledger credit) carries it out through events.

- API: `POST /transfers` and `GET /transfers/{id}` on the transfer-service (port 8081)
- State machine: [`entity/transfer.go`](../services/transfer-service/internal/entity/transfer.go)

---

## Lifecycle

```mermaid
stateDiagram-v2
    [*] --> REQUESTED
    REQUESTED --> FRAUD_APPROVED: FraudApproved
    REQUESTED --> REJECTED: FraudRejected
    FRAUD_APPROVED --> DEBITED: AccountDebited
    FRAUD_APPROVED --> REJECTED: InsufficientFunds
    DEBITED --> COMPLETED: AccountCredited
    DEBITED --> COMPENSATING: CreditFailed
    COMPENSATING --> REVERSED: DebitReversed
    COMPLETED --> [*]
    REJECTED --> [*]
    REVERSED --> [*]
```

| State            | Meaning |
|------------------|---------|
| `REQUESTED`      | Accepted and saved. `TransferRequested` was announced. |
| `FRAUD_APPROVED` | The fraud-service approved it ([rules](fraud.md#rules)). |
| `DEBITED`        | The ledger took the money from the source account. |
| `COMPLETED`      | The ledger credited the destination account. Final. |
| `REJECTED`       | Refused before any money moved: the fraud check failed, or the source had no funds. Final. |
| `COMPENSATING`   | The credit failed and the debit is being undone. |
| `REVERSED`       | The debit was undone and the source has its money back. Final. |

Only these moves exist. A transfer never skips a step, goes back, or leaves a final state. `REJECTED` and `COMPENSATING` always carry a reason, kept as `failure_reason`.

The events in the diagram are the ones the other services publish. The transfer-service reads them and moves the transfer, as described below.

### How events move a transfer

The transfer-service reads `wallet.fraud.events` and `wallet.ledger.events`, in the consumer group `transfer-service.saga-events`. Each event is handled in one database transaction that also records the event as handled, so an event delivered twice is applied once ([ADR-0008](adr/0008-idempotent-consumers-with-inbox-table.md)). The transfer is locked while it changes, so events for the same transfer are applied one at a time.

| Event | Moves the transfer to | Reason kept |
|-------|-----------------------|-------------|
| `FraudApproved` | `FRAUD_APPROVED` | |
| `FraudRejected` | `REJECTED` | the `reason` of the event |
| `AccountDebited` | `DEBITED` | |
| `InsufficientFunds` | `REJECTED` | `insufficient funds` |
| `AccountCredited` | `COMPLETED` | |
| `CreditFailed` | `COMPENSATING` | the `reason` of the event |
| `DebitReversed` | `REVERSED` | |

Events from the two services can arrive in either order. An event that is only possible because earlier steps happened takes the transfer through them: an `AccountDebited` that arrives first moves a `REQUESTED` transfer through `FRAUD_APPROVED` to `DEBITED`, and the `FraudApproved` that arrives afterwards changes nothing. An event that cannot be true of the transfer, such as a debit for a transfer the fraud check rejected, leaves it as it was and is sent to the dead-letter topic for someone to look at. Why, in [ADR-0014](adr/0014-events-out-of-order-in-the-transfer-projection.md).

Failures that may pass, such as the database being briefly unavailable, are retried with a backoff. Events that cannot be applied, an event for an unknown transfer, a version this service does not read or a body that does not match the schema, are dead-lettered to `<topic>.dlq` ([ADR-0009](adr/0009-retry-with-backoff-and-dead-letter-topics.md)).

---

## Starting a transfer

```
POST /transfers
Idempotency-Key: 7c9e6679-7425-40de-944b-e07fc1f90ae7
Content-Type: application/json

{ "from": "acc-001", "to": "acc-002", "amount": 1500, "currency": "BRL" }
```

| Field      | Rule |
|------------|------|
| `from`     | The account the money leaves. Required, at most 64 characters. |
| `to`       | The account the money goes to. Required, at most 64 characters, different from `from`. |
| `amount`   | **Integer, in minor units.** `1500` is R$ 15,00. Greater than zero. Never a decimal number. |
| `currency` | ISO 4217 code in uppercase, e.g. `BRL`. |

The answer is **`202 Accepted`**: the transfer was saved and announced, not carried out.

```
HTTP/1.1 202 Accepted
Location: /transfers/01a23de3-d098-771d-8146-da1ba21b9a51

{ "transfer_id": "01a23de3-d098-771d-8146-da1ba21b9a51", "status": "REQUESTED" }
```

| Status | When |
|--------|------|
| 202 | The transfer was accepted. |
| 400 | The body is not valid (a field is missing, `amount` is not a positive integer, `currency` is not three uppercase letters), or the `Idempotency-Key` header is missing or malformed. |
| 409 | The key was already used for a different request, or the first request with this key is still running. In the second case `Retry-After: 1` is set. |
| 413 | The body is larger than 1 MiB. |
| 422 | The body is well formed but the transfer makes no sense, such as the same account on both sides. |
| 500 | Something failed on our side. Nothing was saved, so it is safe to send the request again. |

### Idempotency

`Idempotency-Key` is required. Send a new unique value, such as a UUID, for each transfer you mean to make, and **send the same value when you retry** after a timeout or a dropped connection.

- Repeating a request with the same key returns **the same response**, with the header `Idempotency-Replayed: true`, and does not create another transfer.
- The same key with a different request (another amount, another account) is a 409.
- A request that fails (4xx or 5xx) does not use up the key. Fix the request and send it again with the same key.
- A key is remembered for 24 hours.
- A key belongs to the caller who sent it, the subject of the token. Another customer who sends the same key makes their own request, and never gets your response.

The mechanism is described in [ADR-0010](adr/0010-idempotent-http-requests-with-transactional-key-store.md).

### What happens to the request

In one database transaction the transfer-service saves the transfer, its first timeline entry, the `TransferRequested` event in the outbox, and the idempotency record. If any of them fails, none is saved. After the commit the outbox relay publishes the event to `wallet.transfer.events` ([ADR-0007](adr/0007-transactional-outbox-with-polling-relay.md)). The correlation ID of the request, from the `X-Correlation-ID` header or generated, is in the event, so the whole saga can be followed in the logs.

---

## Reading a transfer

```
GET /transfers/01a23de3-d098-771d-8146-da1ba21b9a51
```

```json
{
  "id": "01a23de3-d098-771d-8146-da1ba21b9a51",
  "from": "acc-001",
  "to": "acc-002",
  "amount": 1500,
  "currency": "BRL",
  "status": "REJECTED",
  "failure_reason": "daily limit exceeded",
  "created_at": "2026-12-22T21:51:09.976458Z",
  "updated_at": "2026-12-22T21:51:10.311204Z",
  "timeline": [
    { "to": "REQUESTED", "at": "2026-12-22T21:51:09.976458Z" },
    { "from": "REQUESTED", "to": "REJECTED", "reason": "daily limit exceeded", "at": "2026-12-22T21:51:10.311204Z" }
  ]
}
```

`timeline` has one entry for each state the transfer entered, oldest first. The first has no `from`. An entry has a `reason` only when the transfer entered `REJECTED` or `COMPENSATING`: a state it merely passed through, or reached because things went well, has none. `failure_reason` is only present when the transfer was rejected or reversed.

An unknown id, or one that is not a UUID, is a 404.

A transfer that was sent to review (below) has `review_requested_at`.

---

## Transfers past their SLA

The transfer saga is a choreography: this service follows it but does not drive it, and the money is in the ledger, which reverses a debit by itself when a credit fails. So a transfer that stops moving is not compensated from here. A watchdog sends it to a person instead:

- Every `TRANSFER_WATCHDOG_INTERVAL` (default `30s`) it looks for transfers that are not final (`COMPLETED`, `REJECTED`, `REVERSED`) and have not changed for longer than `TRANSFER_SLA` (default `2m`). `0` in either turns it off.
- Each one is written to `transfer_reviews` once, with the state it was stuck in, and logged at WARN as "Transfer stuck past its SLA, sent to review". Every replica runs the watchdog; the primary key decides which one records and logs it.
- `GET /transfers/{id}` shows `review_requested_at`. A reviewed transfer that later finishes keeps it, as a record that it was late.
- The gauge `transfer.stuck`, by `status`, counts the transfers stuck now, and the monitor "Transfers past their SLA" alerts on it (docs/observability.md).

A transfer normally ends within a second; one held up by a consumer that crashed ends within about a minute, when Kafka gives its partitions to another member. Two minutes leaves room for that.

---

## Storage

| Table                  | Content |
|------------------------|---------|
| `transfers`            | The current state, with a `version` that grows with every transition. |
| `transfer_transitions` | One row for each state the transfer entered. Rows are only added, never changed. |
| `transfer_reviews`     | Transfers sent to review for taking longer than the SLA, once each |

The `CHECK` constraints repeat the rules of the state machine that matter to the money: a positive amount, an uppercase currency, two different accounts, a known status. They are the last defence if the application has a bug.

## Following a transfer live

`GET /transfers/{id}/events` is a stream of [Server-Sent Events](https://html.spec.whatwg.org/multipage/server-sent-events.html): the transfer at once, then again each time it changes, until it is final.

```
event: transfer
id: 2
data: {"transfer_id":"…","status":"FRAUD_APPROVED","timeline":[…],…}
```

- The data is the body of `GET /transfers/{id}`; the `id` is the version of the transfer, so a client can tell it already had a state.
- The stream ends after a final state (COMPLETED, REJECTED, REVERSED). It also ends after 10 minutes; a client that still wants it reconnects.
- A comment (`: keep-alive`) every 15 seconds keeps proxies from closing a quiet connection.
- Access is the one of `GET /transfers/{id}`: a customer who is not part of the transfer gets a 404.

The transfer-service learns of a change through PostgreSQL `LISTEN/NOTIFY`: the consumer that moves the transfer sends `pg_notify('transfer_changed', id)` in the transaction of the move, so the notification is delivered when, and only if, the change is committed, and to every replica, whichever one consumed the event. One connection per replica listens (`internal/live`) and wakes the streams of that transfer; several changes close together are sent as the latest state. Should a notification be lost, for example while the listening connection is opened again, each stream also reads the transfer every 5 seconds.

Through the gateway the route has no timeout ([gateway.md](gateway.md)). Checked live: with the fraud-service stopped, a stream stayed open with its keep-alive; once it started again the stream sent REQUESTED, FRAUD_APPROVED, DEBITED and COMPLETED, and closed.

```bash
curl -N -H "Authorization: Bearer $TOKEN" localhost:8000/transfers/<transfer_id>/events
```
