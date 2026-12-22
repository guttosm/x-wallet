# x-wallet

[![CI](https://github.com/guttosm/x-wallet/actions/workflows/ci.yml/badge.svg)](https://github.com/guttosm/x-wallet/actions/workflows/ci.yml)

A payments platform in Go that moves money between accounts without losing or duplicating a cent, even when messages repeat, services crash or a step fails halfway.

It has eight services, each with its own PostgreSQL database, that talk through Kafka. Two distributed transactions run across them, in two different styles, so the trade-off can be compared:

- **Transfers are choreographed.** Each service reacts to the event of the one before it: fraud check, debit, credit, or a reversal when the credit fails.
- **Onboarding is orchestrated.** One service drives document check, login, wallet and e-mail, and undoes the earlier steps when one fails. The same flow also runs on Temporal, for [comparison](docs/adr/0016-own-saga-engine-vs-temporal.md).

This is a portfolio project. The document check is a mock and no real money moves.

![Animated diagram: alice sends R$ 15,00 to a blocked account. The ledger debits her, the credit is refused, and a new entry gives the money back.](docs/images/transfer-reversed.gif)

*Animated diagram of a transfer to a blocked account. You can run the same case in [Try it](#try-it).*

![Animated walkthrough: a terminal runs real commands while the diagram above it follows them. curl sends the transfer, MongoDB lists each message published and consumed, Kafka shows the failed message and the consumer groups without lag, psql shows the rows of each service, and the logs say why the ledger refused the credit.](docs/images/troubleshooting.gif)

*The same failure, investigated: from the transfer id of the answer to the log line with the reason. The commands and their output come from a real run of the local stack ([logging](docs/logging.md#explain-an-error)).*

## What keeps the money safe

| Problem | Mechanism | Decision |
|---------|-----------|----------|
| A crash between saving and publishing loses or invents an event | **Transactional outbox**: the event is saved with the state change, a relay publishes it | [ADR-0007](docs/adr/0007-transactional-outbox-with-polling-relay.md) |
| An event delivered twice is applied twice | **Inbox**: the consumer records each event in the transaction of its effects | [ADR-0008](docs/adr/0008-idempotent-consumers-with-inbox-table.md) |
| A failing message blocks everything behind it | **Retry with backoff**, then a **dead-letter topic** | [ADR-0009](docs/adr/0009-retry-with-backoff-and-dead-letter-topics.md) |
| A client retries a request and moves money twice | **`Idempotency-Key`**, stored with the effects | [ADR-0010](docs/adr/0010-idempotent-http-requests-with-transactional-key-store.md) |
| Money is created or lost by a bug | **Double-entry ledger**, balances derived from immutable entries | [ADR-0012](docs/adr/0012-double-entry-ledger-with-derived-balances.md) |
| A service cannot tell who is calling | **Keycloak**, JWT checked by every API | [ADR-0013](docs/adr/0013-keycloak-as-identity-provider.md) |
| Services disagree on the shape of an event | **Protobuf schemas**, `buf breaking` and contract tests | [ADR-0004](docs/adr/0004-protobuf-event-schemas-with-json-encoding.md) |

The database enforces the ledger rules too: an entry that does not balance is refused at commit, and past entries cannot be changed or deleted.

## How a transfer runs

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant T as transfer-service
    participant F as fraud-service
    participant L as ledger-service

    C->>T: POST /transfers (Idempotency-Key)
    T-->>C: 202 Accepted, transfer_id
    T--)F: TransferRequested

    alt fraud check fails
        F--)T: FraudRejected
        Note over T: REJECTED
    else approved
        F--)L: FraudApproved
        alt insufficient funds
            L--)T: InsufficientFunds
            Note over T: REJECTED
        else debited
            L--)L: AccountDebited
            alt credit succeeds
                L--)T: AccountCredited
                Note over T: COMPLETED
            else credit fails
                L--)L: CreditFailed
                L--)T: DebitReversed
                Note over T: REVERSED
            end
        end
    end

    C->>T: GET /transfers/{id}
    T-->>C: status and timeline
```

Every path of both sagas is in [docs/sequences.md](docs/sequences.md).

## Try it

You need Docker with Compose, Make, `jq` and `uuidgen`.

```bash
make up      # builds and starts the whole stack
make seed    # opens the demo accounts
```

Log in as `alice` and send R$ 15,00 to `bob`. Amounts are integers in cents.

```bash
TOKEN=$(curl -s -X POST localhost:8180/realms/wallet/protocol/openid-connect/token \
  -d grant_type=password -d client_id=wallet-app -d username=alice -d password=password | jq -r .access_token)

curl -i -X POST localhost:8000/transfers \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" \
  -d '{"from":"acc-001","to":"acc-002","amount":1500,"currency":"BRL"}'

curl -s -H "Authorization: Bearer $TOKEN" localhost:8000/transfers/<transfer_id>
curl -s -H "Authorization: Bearer $TOKEN" localhost:8000/accounts/acc-001/balance
```

Now make it fail. Change `to` and watch what the wallet does:

| Send from `acc-001` to | Ends | Why |
|------------------------|------|-----|
| `acc-002` | `COMPLETED` | The money arrives |
| `acc-blocked` | `REVERSED` | The credit is refused, so the debit is reversed |
| `acc-usd` | `REVERSED` | The destination does not hold BRL |
| anyone, with a huge amount | `REJECTED` | A fraud rule refuses it before any money moves |

The full flow, sign-up included, is in [docs/requests.http](docs/requests.http). The e-mails the wallet sends are at <http://localhost:8025>.

To see what every service did with a transfer, search its logs in MongoDB:

```bash
docker exec x-wallet-mongodb mongosh --quiet "mongodb://logs:logs@localhost/logs" --eval \
  'db.logs.find({ saga_id: "<transfer_id>" }).sort({ time: 1 }).forEach(l => print(l.service, l.msg))'
```

## How it is tested

| Layer | What it proves |
|-------|----------------|
| Domain | State machines and ledger rules, with property tests over generated inputs |
| Integration | Outbox, inbox, retries and repositories against real PostgreSQL and Kafka |
| Duplicates | Every event delivered twice leaves the database as one delivery does |
| End to end | Both sagas through the running stack, every outcome and reversal |
| Chaos | Services and Kafka stopped mid-transfer: every transfer still ends, and the books balance |
| Load | 20 transfers a second for 30 seconds on a laptop: p95 of 726 ms from request to final state |

Commands and details are in [docs/testing.md](docs/testing.md).

## Architecture

```mermaid
flowchart LR
    client([Client])
    gw[Gateway · Envoy]
    kc[(Keycloak)]
    kafka{{Apache Kafka}}
    mail[(Mailpit)]

    subgraph transfers["Transfer saga · choreography"]
        trf[transfer-service]
        frd[fraud-service]
        ldg[ledger-service]
    end

    subgraph onboarding["Onboarding saga · orchestration"]
        onb[onboarding-service]
        kyc[kyc-service]
        idn[identity-service]
        wal[wallet-service]
    end

    ntf[notification-service]

    client -->|HTTP + JWT| gw
    gw --> trf
    gw --> onb
    gw --> ldg
    gw --> wal

    trf <--> kafka
    frd <--> kafka
    ldg <--> kafka
    onb <--> kafka
    kyc <--> kafka
    idn <--> kafka
    wal <--> kafka
    kafka --> ntf

    idn -->|Admin API| kc
    gw -.->|JWKS| kc
    ntf -->|SMTP| mail
```

**Stack:** Go 1.27, PostgreSQL 17, Kafka 4, Protobuf, Keycloak, Envoy, OpenTelemetry, Temporal, Testcontainers and k6.

## Known limits

- **A single account handles one debit or credit at a time.** Its row is locked until the transaction ends, so two debits are never checked against the same balance. Different accounts do not wait for each other.
- **A slow message still holds back the next poll.** A consumer handles partitions in parallel, but it fetches more only when all of them are done. A message being retried delays the ones that were not fetched yet.
- **Dead-letter topics are watched but replayed by hand.**
- **The load test is small.** It shows that the design works, not how far it scales.

## Documentation

| Topic | Where |
|-------|-------|
| Diagrams and event flows | [Architecture](docs/architecture.md), [sequences](docs/sequences.md), [events](docs/events.md), [AsyncAPI](docs/asyncapi.yaml) |
| Money | [Transfers](docs/transfers.md), [ledger](docs/ledger.md), [fraud](docs/fraud.md) |
| Customers | [Onboarding](docs/onboarding.md), [identity](docs/identity.md), [notifications](docs/notifications.md), [Temporal version](docs/temporal.md) |
| Running it | [Development](docs/development.md), [testing](docs/testing.md), [gateway](docs/gateway.md), [observability](docs/observability.md), [logging](docs/logging.md) |
| What went wrong and what I learned | [Lessons learned](docs/lessons-learned.md) |

### Architecture decisions

| ADR | Decision |
|-----|----------|
| [0001](docs/adr/0001-record-architecture-decisions.md) | Record architecture decisions |
| [0002](docs/adr/0002-monorepo-with-go-workspace.md)    | Monorepo with a Go workspace and one module per service |
| [0003](docs/adr/0003-kafka-as-message-broker.md)       | Kafka as the message broker |
| [0004](docs/adr/0004-protobuf-event-schemas-with-json-encoding.md) | Protobuf event schemas with JSON encoding |
| [0005](docs/adr/0005-database-migrations-with-goose.md) | Database migrations with goose, applied at startup |
| [0006](docs/adr/0006-messaging-abstraction-with-manual-commits.md) | Messaging abstraction over franz-go, with manual offset commits |
| [0007](docs/adr/0007-transactional-outbox-with-polling-relay.md) | Transactional outbox with a polling relay |
| [0008](docs/adr/0008-idempotent-consumers-with-inbox-table.md) | Idempotent consumers with an inbox table |
| [0009](docs/adr/0009-retry-with-backoff-and-dead-letter-topics.md) | Retry with backoff and dead-letter topics around the handler |
| [0010](docs/adr/0010-idempotent-http-requests-with-transactional-key-store.md) | Idempotent HTTP requests with a transactional key store |
| [0011](docs/adr/0011-choreography-for-transfers-orchestration-for-onboarding.md) | Choreography for transfers, orchestration for onboarding |
| [0012](docs/adr/0012-double-entry-ledger-with-derived-balances.md) | Double-entry ledger with derived balances |
| [0013](docs/adr/0013-keycloak-as-identity-provider.md) | Keycloak as the identity provider |
| [0014](docs/adr/0014-events-out-of-order-in-the-transfer-projection.md) | Events that arrive out of order in the transfer projection |
| [0015](docs/adr/0015-fraud-rules-in-postgresql-at-request-time.md) | Fraud rules decided in PostgreSQL, at the time of the request |
| [0016](docs/adr/0016-own-saga-engine-vs-temporal.md) | Our own saga engine compared with Temporal |

## License

[MIT](LICENSE)
