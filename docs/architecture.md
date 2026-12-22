# Architecture

The C4 model of the wallet, at its first two levels: the system in its world, and the containers inside it. The flows between them are drawn in [sequences.md](sequences.md); the events in [events.md](events.md#catalogue).

## Level 1: System context

```mermaid
C4Context
    title System context of the X Wallet

    Person(customer, "Customer", "Signs up, sends money, follows a transfer")
    Person(operator, "Operator", "Blocks wallets, resumes or cancels onboardings")

    System(wallet, "X Wallet", "Opens accounts and moves money between them, with a double-entry ledger")

    System_Ext(idp, "Keycloak", "Identity provider: logins, roles, tokens")
    System_Ext(mail, "E-mail server", "Mailpit in the Compose stack")
    System_Ext(datadog, "Datadog", "Traces, metrics, logs, dashboards and monitors")

    Rel(customer, wallet, "Signs up, transfers, reads balances", "HTTPS/JSON")
    Rel(operator, wallet, "Admin routes", "HTTPS/JSON")
    Rel(customer, idp, "Logs in, gets a token", "OIDC")
    Rel(operator, idp, "Gets a token", "OAuth 2 client credentials")
    Rel(wallet, idp, "Creates and disables logins; checks tokens", "Admin REST API, JWKS")
    Rel(wallet, mail, "Sends notifications", "SMTP")
    Rel(wallet, datadog, "Telemetry", "OTLP through the Datadog Agent")

    UpdateLayoutConfig($c4ShapeInRow="3", $c4BoundaryInRow="1")
```

## Level 2: Containers

Each service owns its PostgreSQL database (one instance, one database per service) and talks to the others only through Kafka, through its outbox and its inbox. The gateway is the one entrance for clients.

```mermaid
C4Container
    title Containers of the X Wallet

    Person(customer, "Customer")
    Person(operator, "Operator")
    System_Ext(idp, "Keycloak", "Realm wallet")
    System_Ext(mail, "Mailpit", "SMTP")

    Container(gateway, "Gateway", "Envoy", "Routes, checks JWTs, rate limits")

    Container_Boundary(transfers, "Transfer saga: choreography") {
        Container(transfer, "transfer-service", "Go, Gin", "Transfer API and projection of the saga; watchdog of stuck transfers")
        Container(fraud, "fraud-service", "Go", "Limit, daily and velocity rules")
        Container(ledger, "ledger-service", "Go, Gin", "Double-entry ledger: debit, credit, reversal; balances and statements")
    }

    Container_Boundary(onboarding, "Onboarding saga: orchestration") {
        Container(onb, "onboarding-service", "Go, Gin", "Saga orchestrator (pkg/saga): state, deadlines, compensations")
        Container(kyc, "kyc-service", "Go", "Mock document check by CPF")
        Container(identity, "identity-service", "Go", "Creates and disables logins in Keycloak")
        Container(walletsvc, "wallet-service", "Go, Gin", "Wallets: open, block, unblock")
    }

    Container(notify, "notification-service", "Go", "E-mails, each sent at most once")

    ContainerQueue(kafka, "Kafka", "KRaft", "wallet.<aggregate>.events and their dead-letter topics")
    ContainerDb(postgres, "PostgreSQL", "17", "One database per service, each with its outbox and inbox")

    Rel(customer, gateway, "HTTPS")
    Rel(operator, gateway, "HTTPS")
    Rel(gateway, transfer, "/transfers")
    Rel(gateway, ledger, "/accounts")
    Rel(gateway, onb, "/onboardings")
    Rel(gateway, walletsvc, "/admin/wallets")
    Rel(gateway, idp, "JWKS")

    Rel(transfer, kafka, "Events")
    Rel(fraud, kafka, "Events")
    Rel(ledger, kafka, "Events")
    Rel(onb, kafka, "Commands and events")
    Rel(kyc, kafka, "Events")
    Rel(identity, kafka, "Events")
    Rel(walletsvc, kafka, "Events")
    Rel(notify, kafka, "Reads")

    Rel(identity, idp, "Admin API")
    Rel(notify, mail, "SMTP")
    Rel(transfer, postgres, "SQL")

    UpdateLayoutConfig($c4ShapeInRow="4", $c4BoundaryInRow="2")
```

Every service also writes to PostgreSQL; only one such line is drawn, to keep the diagram readable.

| Container | Port | Database | Publishes to | Reads |
|-----------|------|----------|--------------|-------|
| gateway (Envoy) | 8000 | | | |
| transfer-service | 8081 | `transfer` | `wallet.transfer.events` | fraud, ledger |
| fraud-service | 8082 | `fraud` | `wallet.fraud.events` | transfer |
| ledger-service | 8083 | `ledger` | `wallet.ledger.events` | transfer, fraud, ledger, wallet |
| onboarding-service | 8084 | `onboarding` | `wallet.onboarding.events` | kyc, identity, wallet |
| kyc-service | 8085 | `kyc` | `wallet.kyc.events` | onboarding |
| identity-service | 8086 | `identity` | `wallet.identity.events` | onboarding, wallet |
| wallet-service | 8087 | `wallet` | `wallet.wallet.events` | onboarding |
| notification-service | 8088 | `notification` | | onboarding, transfer |
| Keycloak | 8180 | `keycloak` | | |
| Mailpit | 8025 (UI), 1025 (SMTP) | | | |
| Kafka UI | 8090 | | | |

## Why it is shaped like this

| Decision | Record |
|----------|--------|
| A Go workspace with one module per service | [ADR-0002](adr/0002-monorepo-with-go-workspace.md) |
| Kafka, topics per aggregate | [ADR-0003](adr/0003-kafka-as-message-broker.md) |
| Events in Protobuf, encoded as JSON | [ADR-0004](adr/0004-protobuf-event-schemas-with-json-encoding.md) |
| Outbox, inbox, retries and dead letters | [ADR-0007](adr/0007-transactional-outbox-with-polling-relay.md), [ADR-0008](adr/0008-idempotent-consumers-with-inbox-table.md), [ADR-0009](adr/0009-retry-with-backoff-and-dead-letter-topics.md) |
| Choreography for transfers, orchestration for onboarding | [ADR-0011](adr/0011-choreography-for-transfers-orchestration-for-onboarding.md) |
| Double-entry ledger | [ADR-0012](adr/0012-double-entry-ledger-with-derived-balances.md) |
| Keycloak | [ADR-0013](adr/0013-keycloak-as-identity-provider.md) |

Observability is the same in every container: OpenTelemetry traces and metrics, sent over OTLP to the Datadog Agent, with logs linked to traces ([observability.md](observability.md)).
