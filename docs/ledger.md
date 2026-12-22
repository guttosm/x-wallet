# Ledger steps of a transfer

The ledger-service is where the money of a transfer moves. It carries out three steps of the saga, each one a balanced journal entry in a transaction of its own: the **debit** of the source account, the **credit** of the destination, and the **reversal** of the debit when the credit cannot be made. Over HTTP it only answers questions, the balance and the statement of an account ([HTTP API](#http-api), port 8083).

- Steps: [`service/ledger_service.go`](../services/ledger-service/internal/service/ledger_service.go)
- Entries: [`entity/transfer.go`](../services/ledger-service/internal/entity/transfer.go), [`entity/journal_entry.go`](../services/ledger-service/internal/entity/journal_entry.go)
- Why the books work this way: [ADR-0012](adr/0012-double-entry-ledger-with-derived-balances.md)

---

## Steps

| Step | Asked for by | Entry written | Published when it worked | Published when it was refused |
|------|--------------|---------------|--------------------------|-------------------------------|
| `DEBIT` | `FraudApproved` | debit source, credit transit | `AccountDebited` | `InsufficientFunds`, and no entry |
| `CREDIT` | `AccountDebited` | debit transit, credit destination | `AccountCredited` | `CreditFailed` with the `reason`, and no entry |
| `REVERSAL` | `CreditFailed` | the `DEBIT` entry mirrored: debit transit, credit source | `DebitReversed` | |

The ledger reads the events it publishes: `AccountDebited` is what asks for the credit, and `CreditFailed` is what asks for the reversal. There is no coordinator ([ADR-0011](adr/0011-choreography-for-transfers-orchestration-for-onboarding.md)).

A transfer of R$ 15,00 that goes well leaves two entries, and one whose destination is blocked leaves two as well:

```
went well                              destination blocked
DEBIT     debit  acc-001      1500     DEBIT     debit  acc-001      1500
          credit transit:BRL  1500               credit transit:BRL  1500
CREDIT    debit  transit:BRL  1500     REVERSAL  debit  transit:BRL  1500
          credit acc-002      1500               credit acc-001      1500
```

What the steps mean, precisely:

- **A refused step writes nothing.** The books only record money that moved. The refusal is the event.
- **A customer account never goes negative.** The debit is refused when the balance is less than the amount. A balance equal to the amount is enough. System accounts are not checked, since they are the other side of the money that enters the ledger.
- **`InsufficientFunds` is the answer to every debit that cannot be made**: a balance that is too low, a source account that does not exist, one that is `BLOCKED`, and one that holds another currency. The event has no `reason` field and none was added: the client is told `insufficient funds` in every case, and is not told which accounts exist or are blocked. The real reason is in the log line `Debit refused`.
- **The destination must exist, be `ACTIVE` and hold the currency of the transfer.** `CreditFailed` says which of them failed: `destination account not found`, `destination account is blocked` or `destination account does not hold BRL`. It becomes the `failure_reason` the client reads on `GET /transfers/{id}`.
- **A reversal is a new entry.** Entries are never updated or deleted. The reversal names the entry it undoes in `reverses_entry_id`, and gives back what that entry took, as the books recorded it.
- **The transit account is `transit:<currency>`**, such as `transit:BRL`. Accounts hold one currency, so there is one transit account for each. It is a system account, created by the first debit in its currency, and its balance is zero whenever no transfer is between its debit and its credit or reversal.

The transfer-service moves the transfer when it reads each of these events ([transfers](transfers.md#how-events-move-a-transfer)).

---

## What the ledger knows about a transfer

`FraudApproved` carries only the `transfer_id`, and `AccountDebited` does not name the destination. The accounts, the amount and the currency of a transfer are only in `TransferRequested`, so the ledger reads that event too and keeps what it says in its `transfers` table until the saga asks for a step.

| Consumer group | Topics | What it does |
|----------------|--------|--------------|
| `ledger-service.transfer-events` | `wallet.transfer.events` | Records each `TransferRequested`. Moves no money. |
| `ledger-service.saga-events` | `wallet.fraud.events`, `wallet.ledger.events` | Carries out the steps. |

They are two groups on purpose. Kafka gives no order between topics, so a `FraudApproved` can be read before the `TransferRequested` it answers. The step then fails with a temporary error and is retried, and since the other group reads on its own, the transfer is recorded in the meantime. In one group the retry could hold back the very event it is waiting for.

A transfer is recorded once. A `TransferRequested` for a transfer the ledger already knows changes nothing, so what the steps read cannot be rewritten.

---

## How a step is carried out

Each event is handled in one database transaction:

1. The row of the transfer is locked, so the steps of one transfer run one at a time, even on two replicas and across the two topics.
2. If the step already wrote its entry, nothing else happens.
3. The account the step is about is locked (`SELECT … FOR UPDATE`): the source for the debit, the destination for the credit. The debit reads the balance under that lock, so two debits of one account are never checked against the same balance. The reversal locks the source when its posting changes the balance of the account.
4. The entry is saved, or the step is refused.
5. The event of the step is stored in the outbox, with the event that was handled as its `causation_id` and the same `correlation_id` and `saga_id`.
6. The event is recorded as handled in the inbox.

All of it commits together, or none of it does. The relay then publishes the event to `wallet.ledger.events`, keyed by the transfer ([events](events.md#topics-and-keys-of-the-transfer-saga)).

A transaction locks the transfer first and then at most one account, so two transfers between the same accounts in opposite directions cannot deadlock. The transit account is never locked: it is a system account, its balance is not checked, and it is not kept on its row ([Storage](#storage)).

This is tested with real concurrency against PostgreSQL ([`ledger_concurrency_test.go`](../services/ledger-service/internal/service/ledger_concurrency_test.go)): simultaneous debits of one account never take more than it has, whole transfers in opposite directions and around a ring of three accounts end with no deadlock and exact balances, and the same step delivered many times at once writes one entry and publishes one event.

| What arrives | What happens |
|--------------|--------------|
| The same event again | Skipped by the inbox ([ADR-0008](adr/0008-idempotent-consumers-with-inbox-table.md)). |
| The same step in another event | The entry it already wrote is kept. Nothing is written or published again. `UNIQUE (saga_id, step)` refuses a second entry even if the check were skipped. |
| `AccountDebited` for a transfer whose debit was already reversed | Ignored. The money went back to the source, so it is not credited. |
| `FraudRejected`, `InsufficientFunds`, `AccountCredited`, `DebitReversed`, or a type the ledger does not know | Ignored. They ask the ledger for no step. |
| `FraudApproved` for a transfer not recorded yet | Retried with a backoff, while the other group records the transfer. Dead-lettered if it is still unknown after the last attempt. |
| A failure that may pass, such as the database being briefly unavailable | Retried with a backoff ([ADR-0009](adr/0009-retry-with-backoff-and-dead-letter-topics.md)). |
| An event that can never be handled: not a valid event, a version this service does not read, a payload that does not match its transfer, or a `TransferRequested` with no account, the same account on both sides, an amount that is not positive or a currency that is not a code | Sent to the dead-letter topic of the topic it came from. |
| An event that contradicts the books: `AccountDebited` or `CreditFailed` for a transfer the ledger never recorded or that has no `DEBIT` entry, `AccountDebited` with another account, amount or currency than the transfer asked, `CreditFailed` for a transfer whose credit went through | Sent to `wallet.ledger.events.dlq`. The books stay as they are. |

The last row cannot happen while the ledger is the only one that publishes to `wallet.ledger.events`: it publishes `AccountDebited` in the transaction that writes the `DEBIT` entry. It is there so an event published by hand, or by a bug, moves no money.

---

## Storage

| Table | Content |
|-------|---------|
| `accounts` | The customer accounts and the system accounts, each with one currency and a status, `ACTIVE` or `BLOCKED`. `balance` is a cache of the balance of a customer account. It stays `0` for a system account and means nothing there. |
| `journal_entries` | One row per entry, with the saga and the step that wrote it, and the entry it reverses if it is a reversal. Rows are only added. |
| `postings` | The sides of each entry: an account, `DEBIT` or `CREDIT`, and an amount. Rows are only added. |
| `account_balances` | A view: the credits of each account minus its debits, added up from the postings. It is what the cached balances are checked against. |
| `transfers` | One row per transfer the ledger was told about: the two accounts, the amount, the currency and when it was requested. Rows are only added. It says what was asked; the journal says what was done. |

The postings are the source of truth, and `accounts.balance` is a copy of what they add up to. It is there so a debit reads one row and not the whole history of the account. Only the trigger `postings_apply_to_balance` is meant to write it, in the transaction of the posting, so the two commit together or not at all. The [reconciliation](#reconciliation) compares them.

The balance of a system account is not cached, on purpose. Every transfer posts to `transit:<currency>`, so a balance on that row would make all the transfers of a currency queue for its lock.

To see what the ledger did about a transfer:

```sql
SELECT e.step, p.side, p.account_id, p.amount, p.currency, e.reverses_entry_id, e.created_at
FROM journal_entries e JOIN postings p ON p.entry_id = e.id
WHERE e.saga_id = '…'
ORDER BY e.created_at, p.id;
```

To check that no money is waiting between two steps:

```sql
SELECT account_id, balance FROM account_balances WHERE account_id LIKE 'transit:%';
```

---

## Demo seed

The seed opens the accounts the examples use and deposits their initial balances. The image has no shell and no `psql`, so it is the service binary run with an argument, as the healthcheck is:

```bash
docker compose run --rm ledger-service seed     # or: make seed
```

| Account | Type | Status | Currency | Initial balance | What it is for |
|---------|------|--------|----------|-----------------|----------------|
| `acc-001` | `CUSTOMER` | `ACTIVE` | BRL | `100000` (R$ 1.000,00) | The source of the example transfers. |
| `acc-002` | `CUSTOMER` | `ACTIVE` | BRL | `50000` (R$ 500,00) | The destination of the example transfers. |
| `acc-003` | `CUSTOMER` | `ACTIVE` | BRL | `25000` (R$ 250,00) | A third account, for transfers in several directions. |
| `acc-empty` | `CUSTOMER` | `ACTIVE` | BRL | `0` | A source with no money: the transfer ends `REJECTED`, `insufficient funds`. |
| `acc-blocked` | `CUSTOMER` | `BLOCKED` | BRL | `0` | A destination that refuses the credit: the transfer ends `REVERSED`, `destination account is blocked`. |
| `acc-usd` | `CUSTOMER` | `ACTIVE` | USD | `10000` (US$ 100.00) | A destination in another currency: a transfer in BRL ends `REVERSED`, `destination account does not hold BRL`. |
| `funding:BRL` | `SYSTEM` | `ACTIVE` | BRL | `-175000` | Where the BRL deposits come from. |
| `funding:USD` | `SYSTEM` | `ACTIVE` | USD | `-10000` | Where the USD deposit comes from. |

- **A deposit is a journal entry like any other**: debit `funding:<currency>`, credit the account. The funding account is a system account and goes negative by what it deposited, so the ledger still sums to zero in each currency.
- **Running it again changes nothing.** An account is opened by an insert that the primary key refuses the second time. A deposit is written under a `saga_id` derived from the account id (a UUID v5) and the step `SEED`, so `UNIQUE (saga_id, step)` refuses a second one. Nothing is read first to decide, so two seeds running at the same time cannot both deposit. The seed is not a saga: the pair is only its idempotency key.
- **It is one transaction.** Either every account and every deposit is there, or none is. What was opened and what already existed is in the log, one `Account seeded` line per account.
- **An account that already exists is kept.** It gets its deposit if it does not have one. If it has another type or currency than the seed needs, the seed fails and changes nothing.
- **The key is the account, not the amount.** Changing an amount in [`seed/seed.go`](../services/ledger-service/internal/seed/seed.go) deposits nothing into a database that was already seeded. `docker compose down -v` starts over.
- It applies the pending migrations first, so it also works before the service started for the first time. The seed itself only talks to PostgreSQL, but it loads the configuration of the service, so every required setting must be there, as it is in the container.

---

## Known limits

- **Accounts are opened by events or by the seed.** The account of a customer is opened when the ledger reads `WalletCreated`; the demo accounts come from the [seed](#demo-seed). A transfer from an account that does not exist ends `REJECTED` with `insufficient funds`.
- **A refused debit can be answered twice.** A refusal writes no entry, so a second `FraudApproved` for the same transfer, under another event id, is judged again and publishes a second answer. The fraud-service decides a transfer once, so this takes an event published by hand. If the account received money in between, the second answer is a debit: the ledger then carries the transfer out, while the transfer-service, which already rejected it, dead-letters the events of the ledger. The refusal would have to be recorded for the ledger to hold on to its first answer.
- **A `FraudApproved` that is dead-lettered leaves the transfer `FRAUD_APPROVED`.** It happens when the ledger cannot record the `TransferRequested` for as long as the retries last (about 8 seconds), for example because that event was itself dead-lettered. Replaying the dead letter once the transfer is recorded carries the step out. The transfer-service sends transfers that stopped to review ([transfers](transfers.md#transfers-past-their-sla)).
- **The books are checked from the outside.** That every entry balances is enforced by the database. That the whole ledger sums to zero and that the transit accounts hold only the transfers in flight is checked by the [reconciliation](#reconciliation), and so are the cached balances. It writes what it finds to the log and to metrics. It never corrects the books, and nothing moves a stuck transfer on by itself.

---

## HTTP API

The ledger answers two questions about an account over HTTP: what it holds and what happened to it. Both only read. Money moves through the saga, never through this API. Locally the service listens on port 8083.

Amounts are integers in minor units (cents), so `8500` is 85.00. Errors come in the format every service uses: `{"code": "...", "message": "...", "timestamp": "..."}` ([logging.md](logging.md#error-responses)).

### Balance of an account

```bash
curl http://localhost:8083/accounts/acc-001/balance
```

```json
{
  "account_id": "acc-001",
  "currency": "BRL",
  "balance": 8500
}
```

The balance is the credits of the account minus its debits. For a customer account it is read from `accounts.balance`, the same number a debit is checked against. For a system account it is added up from the postings when the request is made (the `account_balances` view). The postings stay the source of truth ([ADR-0012](adr/0012-double-entry-ledger-with-derived-balances.md)). An account with no postings holds `0`, and a system account, such as `transit:BRL`, may be negative.

An account that does not exist is a 404:

```json
{ "code": "account_not_found", "message": "Account not found", "timestamp": "2026-12-22T15:02:11.482Z" }
```

### Statement of an account

```bash
curl "http://localhost:8083/accounts/acc-001/statement?limit=2"
```

```json
{
  "items": [
    {
      "entry_id": "0194f3a2-9d10-7a31-b6c2-5e8f0a1b2c3d",
      "side": "DEBIT",
      "amount": 1500,
      "currency": "BRL",
      "description": "transfer debit: source to transit",
      "saga_id": "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17",
      "step": "DEBIT",
      "created_at": "2026-12-22T12:01:30.117204Z"
    },
    {
      "entry_id": "0194f3a2-8a00-7c12-a4d5-6b7c8d9e0f1a",
      "side": "CREDIT",
      "amount": 100000,
      "currency": "BRL",
      "description": "seed deposit to acc-001",
      "saga_id": "2054cd55-5770-5cc7-b2d8-f25fcdadc3b1",
      "step": "SEED",
      "created_at": "2026-12-22T12:00:00Z"
    }
  ],
  "next_cursor": "MTc"
}
```

The statement has one item for each posting of the account, newest first. `side` is `DEBIT` when the money left the account and `CREDIT` when it entered, and `amount` is always positive. `saga_id` and `step` say which transfer and which of its steps wrote the entry. A [seed](#demo-seed) deposit is not a saga, but it has both as well: the key the seed derives from the account, and the step `SEED`. They are left out for an entry written with neither. `created_at` is in UTC.

| Parameter | Meaning |
|-----------|---------|
| `limit` | How many items a page has, from 1 to 100. 20 when it is not sent. |
| `cursor` | Where the page starts: the `next_cursor` of the page before. Not sent for the first page. |

To read the next page, send `next_cursor` back as `cursor`, exactly as it came:

```bash
curl "http://localhost:8083/accounts/acc-001/statement?limit=2&cursor=MTc"
```

The last page has no `next_cursor`, and that is how a client knows it is done. It is never sent on to an empty page: the ledger reads one posting more than the page holds to know whether another page follows.

The cursor is opaque. Today it holds the id of the last posting of the page, but a client must not build one or read anything into it. Pages are cut by that id and not by an offset, so a posting written while a client is between two pages neither repeats an item nor hides one. It is newer than everything the client has still to read, and shows up when the statement is read again from the top.

| Request | Answer |
|---------|--------|
| An account that does not exist | 404, `Account not found`. |
| An account with no postings | 200, `{"items": []}`. |
| `limit` that is not an integer from 1 to 100 | 400, `Invalid request`. |
| `cursor` that was not handed out by this API | 400, `Invalid request`. |

---

## Reconciliation

The database refuses an entry that does not balance, but it cannot tell whether the books as a whole still make sense. A job inside the ledger-service reads them once when the service starts and then every `RECONCILIATION_INTERVAL`, and writes what it finds to the log. It only reads: it never corrects the books.

- Job: [`reconciliation/reconciler.go`](../services/ledger-service/internal/reconciliation/reconciler.go)
- Decision: [`entity/reconciliation.go`](../services/ledger-service/internal/entity/reconciliation.go)
- Queries: [`postgres/reconciliation_repository.go`](../services/ledger-service/internal/postgres/reconciliation_repository.go)

### What is checked

Each currency is checked on its own, so a problem in USD says nothing about BRL.

| Check | Rule | When it does not hold |
|-------|------|-----------------------|
| `GLOBAL_SUM` | The credits minus the debits of every posting are zero. | Divergence: money was created or destroyed. |
| `TRANSIT_BALANCE` | The balance of `transit:<currency>` is exactly the amount of the transfers in flight: the ones with a `DEBIT` entry and neither a `CREDIT` nor a `REVERSAL`. With none in flight, the transit account is zero. | Divergence: money is in the transit account that no transfer will take out, or was taken out twice. |
| `CACHED_BALANCE` | The `balance` of every customer account is the sum of its postings. | Divergence: the postings are right, but debits are checked against a wrong balance. |
| `STUCK_SAGAS` | No transfer in flight was debited more than `RECONCILIATION_STUCK_AFTER` ago. | Warning: the money is accounted for, but the transfer stopped. |

The numbers are read in one `REPEATABLE READ`, read-only transaction, so they describe the same moment. A transfer that commits its credit while the job runs is seen entirely before it or entirely after it, and cannot look like a divergence. The transaction takes no lock, so the steps of the saga do not wait for it.

### What a pass reads

Postings are only ever added, so the job does not add up the whole ledger on every pass. It remembers in memory what the settled part of the ledger adds up to, and reads only the postings after it.

- **What settled means.** A posting gets its id when it is written and appears when its transaction commits, so a lower id can appear after a higher one. A pass marks where the ledger ends. The mark is settled once every transaction that was running at that time has ended: nothing can appear before it anymore. Until then the postings after the last settled mark are read again.
- **Recount.** Everything is counted from the first posting when the service starts, and again every 24 hours. Nothing is stored, so a restart always recounts.
- **Cached balances.** Comparing them means reading every posting, so `CACHED_BALANCE` is checked on a recount. While a balance is off it is checked on every pass, so the alert stops on the first pass after the balance is right again.

### The three outcomes

| Outcome | Log | What it means |
|---------|-----|---------------|
| The books are sound | Nothing, besides `Ledger reconciled` at `DEBUG`. | No divergence in any currency. Transfers in flight within the grace period are part of sound books. |
| Stuck transfers | One `WARN` per currency, `Ledger reconciliation found stuck sagas`. | Not a divergence. The usual causes are a consumer that is down, or an event that was dead-lettered. |
| Divergence | One `ERROR` per check and currency, `Ledger reconciliation diverged`. | The books are wrong. It is repeated on every pass for as long as it lasts. |

A pass that cannot read the books, such as the database being down, is one `ERROR`, `Ledger reconciliation failed`, and the next pass tries again. It says nothing about the books.

### What an alert looks like

```json
{"time":"2026-12-22T15:02:11.482913Z","level":"ERROR","msg":"Ledger reconciliation diverged","service":"ledger-service","env":"local","version":"dev","check":"GLOBAL_SUM","currency":"BRL","expected":0,"actual":700,"difference":700}
{"time":"2026-12-22T15:02:11.483020Z","level":"ERROR","msg":"Ledger reconciliation diverged","service":"ledger-service","env":"local","version":"dev","check":"TRANSIT_BALANCE","currency":"BRL","expected":1500,"actual":2000,"difference":500,"sagas":1}
{"time":"2026-12-22T15:02:11.483064Z","level":"ERROR","msg":"Ledger reconciliation diverged","service":"ledger-service","env":"local","version":"dev","check":"CACHED_BALANCE","currency":"BRL","expected":0,"actual":250,"difference":250,"accounts":1}
{"time":"2026-12-22T15:02:11.483101Z","level":"WARN","msg":"Ledger reconciliation found stuck sagas","service":"ledger-service","env":"local","version":"dev","check":"STUCK_SAGAS","currency":"BRL","expected":0,"actual":3000,"difference":3000,"sagas":2,"oldest_debit_at":"2026-12-22T14:50:00Z","saga_ids":["0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17","0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e18"]}
{"time":"2026-12-22T15:03:11.481377Z","level":"ERROR","msg":"Ledger reconciliation failed","service":"ledger-service","env":"local","version":"dev","error":"failed to reconcile the ledger: failed to open the reconciliation snapshot: ..."}
```

The messages and the attributes are stable, so an alert rule can match them: `msg` and `check` say what is wrong, and `currency` says where.

| Attribute | Meaning |
|-----------|---------|
| `check` | `GLOBAL_SUM`, `TRANSIT_BALANCE`, `CACHED_BALANCE` or `STUCK_SAGAS`. |
| `currency` | The currency whose books the line is about. |
| `expected` | What the number should be, in minor units: `0` for the sum, the amount in flight for the transit balance, `0` for the others. |
| `actual` | What it is: the sum of the postings, the transit balance, how far the cached balances are off in total, or the amount the stuck transfers hold. |
| `difference` | `actual` minus `expected`. For the sum and the transit balance, positive is money that should not be there. For `CACHED_BALANCE` it has no direction: the errors are added up without their signs, so two of them cannot cancel out. |
| `sagas` | How many transfers are in flight (`TRANSIT_BALANCE`) or stuck (`STUCK_SAGAS`). |
| `accounts` | Only for `CACHED_BALANCE`: how many customer accounts have a wrong balance. |
| `oldest_debit_at`, `saga_ids` | Only for `STUCK_SAGAS`: when the oldest one was debited, and the ids of up to five of them, oldest first. The query in [Storage](#storage) shows what the ledger did about each. |

### Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `RECONCILIATION_INTERVAL` | `1m` | How often the books are checked, as a Go duration (`30s`, `1m`, `1h`). `0` turns the job off, and the service says so in a `WARN` when it starts. |
| `RECONCILIATION_STUCK_AFTER` | `5m` | How long a debited transfer may wait for its credit or its reversal before it is reported. `0` turns the warning off. |

The service **does not start** with a value it cannot read: one that is not a duration, a number without a unit other than `0`, or a negative one. The error names the setting and the value, together with whatever else is wrong in the configuration, and the process exits with a code other than zero. Only an explicit `0` turns something off. The settings every service shares, such as `LOG_LEVEL`, are in the [README](development.md#configuration).

### Metrics

The job records OpenTelemetry metrics the way the outbox relay does. They are exported once the service has a meter provider.

| Metric | Type | Attribute | Meaning |
|--------|------|-----------|---------|
| `ledger.reconciliation.runs` | Counter | `outcome`: `ok`, `diverged`, `failed` | The passes, by how they ended. |
| `ledger.reconciliation.postings_sum` | Gauge | `currency` | The sum of the postings. Zero in sound books. |
| `ledger.reconciliation.transit_unexplained` | Gauge | `currency` | The transit balance minus the amount in flight. Zero in sound books. |
| `ledger.reconciliation.in_flight_sagas` | Gauge | `currency` | The transfers between their debit and their credit or reversal. |
| `ledger.reconciliation.stuck_sagas` | Gauge | `currency` | The ones of them that passed the grace period. |

`CACHED_BALANCE` has no gauge of its own. A pass that finds it counts as `diverged`, and the log line says how far the balances are off.

The gauges show the last pass that read the books. While passes fail they keep their values, and `runs` with `outcome="failed"` grows.

### Limits

- **Every replica runs the job.** It only reads, so nothing breaks, but each replica does its own recount and writes its own alert.
- **A transfer is stuck by the clock of the service.** Its `DEBIT` entry is compared with the time of the replica that runs the pass.
- **A recount reads every posting.** It happens at every start and every 24 hours, and takes longer as the ledger grows. A ledger with years of entries would start from a stored checkpoint instead.
- **A wrong cached balance can go unseen for up to a day.** It is found on the next recount. The same goes for a settled posting that was changed by hand, around the rules of the database.
- **A long transaction delays the settled mark.** The numbers stay right, but each pass reads more until it ends.
