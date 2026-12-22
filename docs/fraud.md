# Fraud check

Every transfer is checked before any money moves. The fraud-service reads `TransferRequested`, applies its rules to the **source account**, and answers with `FraudApproved` or `FraudRejected`. It has no API of its own besides the health probes (port 8082).

- Rules: [`entity/limits.go`](../services/fraud-service/internal/entity/limits.go)
- Check: [`service/fraud_service.go`](../services/fraud-service/internal/service/fraud_service.go)
- Why it works this way: [ADR-0015](adr/0015-fraud-rules-in-postgresql-at-request-time.md)

---

## Rules

The rules are checked in this order, and the first one that is broken rejects the transfer:

| Rule | Rejects a transfer when | `reason` in `FraudRejected` |
|------|-------------------------|-----------------------------|
| `TRANSFER_LIMIT` | Its amount is greater than the limit of one transfer. | `transfer limit exceeded` |
| `DAILY_LIMIT` | Its amount, added to what the account already sent on that day in that currency, is greater than the daily limit. | `daily limit exceeded` |
| `VELOCITY` | The account already has the maximum number of transfers within the window. | `too many transfers in a short period` |

What the rules mean, precisely:

- **Reaching a limit is allowed.** With a daily limit of R$ 250,00, an account that sent R$ 200,00 may send R$ 50,00 more, and not R$ 50,01.
- **Only approved transfers count.** A transfer that was refused uses up nothing of the day and does not enter the window.
- **The day is the UTC day** of the moment the transfer was requested. Each currency has a total of its own, compared with the same limit.
- **The window slides.** With 5 transfers in 10 minutes, a sixth one is refused until the first of them is 10 minutes old. Transfers of every currency count, and the window does not stop at midnight.
- **A transfer is judged at the moment it was requested** (`occurred_at` of the event), not when it is checked. Transfers that waited while the service was down are judged as if it had not been.
- **The reason names the rule, not the limit.** It becomes the `failure_reason` the client reads on `GET /transfers/{id}`.

The transfer-service moves the transfer to `FRAUD_APPROVED` or to `REJECTED` when it reads the answer ([transfers](transfers.md#how-events-move-a-transfer)).

---

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `FRAUD_MAX_TRANSFER_AMOUNT` | `1000000` | The most one transfer may move, in minor units. R$ 10.000,00. |
| `FRAUD_DAILY_LIMIT` | `3000000` | The most an account may send in a day, in each currency, in minor units. R$ 30.000,00. |
| `FRAUD_VELOCITY_MAX_TRANSFERS` | `5` | The most transfers an account may make within the window. |
| `FRAUD_VELOCITY_WINDOW` | `10m` | The window, as a Go duration: `90s`, `10m`, `1h`. |

Every value must be greater than zero. The service **does not start** with a limit of zero, a negative one or one it cannot read, since that would silently reject every transfer. The limits are the same for every account, and are read at startup. The settings every service needs, such as `DATABASE_URL` and `LOG_LEVEL`, are in the [README](development.md#configuration).

To try the rules locally with tighter limits:

```bash
FRAUD_MAX_TRANSFER_AMOUNT=10000 FRAUD_VELOCITY_MAX_TRANSFERS=2 docker compose up -d fraud-service
```

---

## How a transfer is checked

The service reads `wallet.transfer.events` in the consumer group `fraud-service.transfer-events`. Each event is handled in one database transaction:

1. The source account is locked, so two transfers of one account are never checked against the same history, even by two replicas.
2. If the transfer already has a decision, nothing else happens. A decision is final.
3. The total of the day and the number of approved transfers in the window are read.
4. The rules are applied, and the decision is saved. An approved amount is added to the total of the day.
5. `FraudApproved` or `FraudRejected` is stored in the outbox, with the event that was handled as its `causation_id` and the same `correlation_id` and `saga_id`.
6. The event is recorded as handled in the inbox.

All of it commits together, or none of it does. The relay then publishes the answer to `wallet.fraud.events`, keyed by the transfer ([events](events.md#topics-and-keys-of-the-transfer-saga)).

| What arrives | What happens |
|--------------|--------------|
| The same event again | Skipped by the inbox ([ADR-0008](adr/0008-idempotent-consumers-with-inbox-table.md)). |
| The same transfer in another event | The decision it already has is kept. Nothing is published again. |
| An event of another type | Ignored. |
| A failure that may pass, such as the database being briefly unavailable | Retried with a backoff ([ADR-0009](adr/0009-retry-with-backoff-and-dead-letter-topics.md)). |
| An event that can never be handled: not a valid event, a version this service does not read, a payload that does not match its transfer, or a transfer with no source account, an amount that is not positive or a currency that is not a code | Sent to `wallet.transfer.events.dlq`. The transfer gets no answer and stays `REQUESTED`. |

---

## Simulated failures

For the chaos tests the fraud check can be made slow or unreliable on purpose. Both settings are off by default, and the service logs a warning at start when either is on.

| Setting | Default | Effect |
|---------|---------|--------|
| `FRAUD_FAULT_LATENCY` | `0` | Every `TransferRequested` waits this long before it is checked, e.g. `200ms` |
| `FRAUD_FAULT_ERROR_RATE` | `0` | The share of checks that fail, from `0` to `1` |

A failed check decides and writes nothing, and fails with a temporary error: the retry policy tries the event again with backoff, and dead-letters it after its fifth attempt, as it would for a real outage of the database. `pkg/chaos` holds the faults, so other services can use them.

`TestFlakyFraudCheck` in `tests/chaos` runs the saga with 200 ms and one check in five failing: every saga converges and none is dead-lettered.

## Storage

| Table | Content |
|-------|---------|
| `fraud_decisions` | One row per transfer: the account, the amount, when it was requested, `APPROVED` or `REJECTED`, and the rule and reason of a rejection. Rows are only added. |
| `daily_totals` | One row per account, day and currency: the amount and the number of the approved transfers. |

The velocity rule counts rows of `fraud_decisions`, through an index on the approved transfers of each account by time. `daily_totals` is updated in the transaction that adds the decision, so the two always agree.

To see why a transfer was refused:

```sql
SELECT status, rule, reason, requested_at, decided_at FROM fraud_decisions WHERE transfer_id = '…';
```

---

## Known limits

- An amount that was approved stays in the total of the day even if the transfer later fails in the ledger.
- The day turns at midnight UTC, which is 21:00 in Brazil.
- Every account and every currency has the same limits.
- When transfers of one account are checked out of the order they were requested, the velocity rule can refuse one that would have fit. It never lets one through that would not.

The reasoning, and what each of these would take to change, is in [ADR-0015](adr/0015-fraud-rules-in-postgresql-at-request-time.md).
