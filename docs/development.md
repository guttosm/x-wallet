# Development

How to configure, run, test and change the services. To only see the wallet work, the [README](../README.md#try-it) is enough.

## Running one service from source

The other services and the infrastructure stay in containers:

```bash
make infra-up                                   # PostgreSQL, Kafka and Kafka UI only
docker compose up -d keycloak                   # For the services with protected routes
cp services/ledger-service/.env.example services/ledger-service/.env
make run SERVICE=ledger-service
```

The transfer, ledger, onboarding and wallet services check tokens with the keys of Keycloak. They start without it, but answer 401 to every token until it is up.

## Configuration

Every service reads its settings from the environment, or from a `.env` file in its folder when it runs from source (`services/<name>-service/.env.example` has the values for a local run). The environment wins over the file.

| Variable        | Required | Default | Meaning |
|-----------------|----------|---------|---------|
| `SERVER_PORT`   | yes      |         | The port the HTTP server listens on. |
| `DATABASE_URL`  | yes      |         | The PostgreSQL connection URL of the database the service owns. The service opens at most 16 connections, unless the URL sets `pool_max_conns` (`...?sslmode=disable&pool_max_conns=8`). |
| `KAFKA_BROKERS` | yes      |         | The Kafka bootstrap brokers, separated by commas. |
| `KAFKA_TLS`     | no       | `false` | TLS 1.2+ to the brokers, for a managed Kafka such as Amazon MSK. |
| `LOG_LEVEL`     | no       | `info`  | The least severe level that is logged: `debug`, `info`, `warn` or `error`. |
| `AUTH_ISSUER`   | with protected routes | | The issuer the tokens must name ([docs/identity.md](identity.md#protecting-the-apis)). |
| `AUTH_JWKS_URL` | with protected routes | | Where the signing keys of the issuer are, as the service reaches it. |

`AUTH_ISSUER` and `AUTH_JWKS_URL` are required by the transfer, ledger, onboarding and wallet services. The other four have no protected route and do not read them.

Some variables are read by the libraries and not by the configuration of the service, so they work only as real environment variables, not in `.env`: `OTEL_*` (OpenTelemetry), `AWS_*` (Amazon SES) and `GIN_MODE`. So does the `SERVER_PORT` of the `healthcheck` argument, which only the containers use.

A service **does not start** with a configuration that is not valid: the error names every required setting that is missing and every value that cannot be used, all at once, and the process exits with a code other than zero.

The settings of one service are in its own document: the limits of the fraud rules in [docs/fraud.md](fraud.md#configuration), the reconciliation of the books in [docs/ledger.md](ledger.md).

The pools of every replica of every service must fit in `max_connections` of PostgreSQL. Compose sets it to 200.

A service stops on `SIGINT` or `SIGTERM`, also while it is still waiting for the database or the broker at startup: it stops accepting requests, lets the ones in flight end, and then stops its consumers and closes its connections. A server that cannot listen, for example because the port is taken, releases the same resources before the process exits.

## Tests

```bash
make test            # Run every test (needs Docker for Testcontainers)
make test-short      # Run only the unit tests (no Docker needed)
make test-domain     # Fail if the domain layer (internal/entity) is covered under 80%
make coverage        # Coverage report

# Suites against the docker-compose stack, which they start and seed themselves
make test-e2e        # Both sagas end to end: every outcome and compensation
make test-chaos      # Services and Kafka taken down mid-saga; run it alone
make test-load       # k6 load test: LOAD_RATE=20 LOAD_DURATION=1m LOAD_P95_MS=5000
```

Tests are table-driven and run in parallel: every test and subtest calls `t.Parallel()`, and `make lint` fails when one does not (`paralleltest`, `tparallel`). The tests of a package share one PostgreSQL container, each with a database of its own, and the Kafka tests share one broker, each with its own topics and groups. The few that cannot run in parallel, because they set environment variables or replace something the whole process shares, say why next to the test.

What each layer covers (domain, integration, duplicates, end to end, chaos and load) is in [docs/testing.md](testing.md).

## Development tasks

```bash
make lint           # Run golangci-lint on every module
make fmt            # Format code (gofmt + gofumpt)
make hooks          # Enable the pre-commit hook that lints staged Go code
make proto          # Lint the event schemas and regenerate pkg/contracts/gen
make tidy           # Clean up go.mod/go.sum of every module
make build          # Compile every service into ./bin
make clean          # Remove binaries + coverage
```

`make lint` and `make fmt` need [golangci-lint v2](https://golangci-lint.run/docs/welcome/install/). The pre-commit hook falls back to the golangci-lint Docker image when it is not installed, and `make proto` always runs buf in Docker.

## Docker

```bash
make up               # Start all services
make infra-up         # Start only PostgreSQL, Kafka and Kafka UI
make seed             # Open the demo accounts and deposit their initial balances
make down             # Stop all containers
make up-datadog       # The stack plus the Datadog Agent (needs DD_API_KEY, see docs/observability.md)
make down-datadog     # Stop the stack started with up-datadog
make reset            # Stop all containers and delete the data volumes
```

| Dependency | From the host           | From a container |
|------------|-------------------------|------------------|
| PostgreSQL | `localhost:5432`        | `postgres:5432`  |
| Kafka      | `localhost:9094`        | `kafka:9092`     |
| Kafka UI   | <http://localhost:8090> | n/a              |

These three ports are published on `127.0.0.1` only: the database and the broker of the Compose stack have development credentials and no authentication, so they are not offered to the network the machine is on.

The service images are built for production, not only for the Compose stack:

- **Distroless** (`gcr.io/distroless/static`): the static binary, CA certificates and a non-root user. No shell, no package manager.
- **Non-root**: user `65532`. In Compose the root file system is read-only, every Linux capability is dropped and privilege escalation is off.
- **Reproducible**: both base images are pinned by digest (Dependabot keeps them current) and the binary is built with `-trimpath` and no build id, so two builds of the same commit produce the same executable.
- **Healthcheck**: there is no `wget` in the image, so the container runs `/service healthcheck`, which calls `/readyz` of the service itself.

## Project structure

The repository is a Go workspace (`go.work`). Every service is its own module and follows the same layout:

```
x-wallet/
├── pkg/                      # Shared module
│   ├── aftercommit/          # Hooks run once a transaction committed
│   ├── auth/                 # JWT verification against the JWKS of Keycloak, guards, roles
│   ├── bootstrap/            # Service entrypoint, required settings, shared defaults and cleanup
│   ├── chaos/                # Faults injected on purpose, for the chaos tests
│   ├── contracts/            # Event schemas (Protobuf) and generated Go code
│   ├── database/             # PostgreSQL connection and migration runner
│   ├── events/               # Event envelope
│   │   ├── catalogue/        # Who publishes and consumes each event; renders AsyncAPI
│   │   └── contracttest/     # Checks that events respect their schema, and example events
│   ├── health/               # Liveness and readiness endpoints
│   ├── idempotency/          # Idempotency-Key middleware and key store
│   ├── inbox/                # Idempotent consumers: processed_messages and handler
│   ├── integration/          # Outbox, Kafka, retry and inbox tested together
│   ├── logger/               # Structured JSON logger
│   ├── messaging/            # Publisher and subscriber contracts
│   │   └── kafka/            # Kafka implementation
│   ├── middleware/           # Correlation ID, request log, recovery, errors and the error body
│   ├── outbox/               # Transactional outbox: write helper and relay
│   ├── retry/                # Retry with backoff and dead-letter topics for handlers
│   ├── saga/                 # Orchestrated saga engine: state, deadlines, compensations
│   ├── sagametrics/          # Metrics shared by both sagas
│   ├── server/               # HTTP server that runs until shutdown, and the container healthcheck
│   ├── telemetry/            # OpenTelemetry setup and trace propagation through Kafka
│   └── testutil/             # Helpers for the integration tests: containers, database snapshots
├── services/
│   └── <name>-service/
│       ├── cmd/<name>-service/ # Entrypoint
│       ├── migrations/       # SQL migrations, applied at startup
│       └── internal/         # Each service has the packages it needs
│           ├── app/          # Wiring of the service and its Kafka consumers
│           ├── config/       # Configuration
│           ├── dto/          # Request and response bodies
│           ├── entity/       # Domain entities and state machines
│           ├── httpapi/      # HTTP handlers and router
│           ├── postgres/     # PostgreSQL repositories
│           ├── service/      # Business logic and the repository interfaces it needs
│           ├── keycloak/     # identity: client of the Keycloak admin API
│           ├── live/, timeout/          # transfer: live updates, watchdog of late transfers
│           ├── mail/, templates/        # notification: senders and e-mail templates
│           ├── reconciliation/, seed/   # ledger: check of the books, demo accounts
│           └── temporal/     # onboarding: the same saga as a Temporal workflow
├── tests/                    # Suites against the docker-compose stack (one module, build tags)
│   ├── stack/                # Drives the stack: Compose, the APIs, the books
│   ├── e2e/                  # End-to-end tests of the sagas
│   ├── chaos/                # Services and Kafka taken down mid-saga
│   └── load/                 # k6 script and its Go driver
├── scripts/
│   ├── domain-coverage.sh    # Coverage gate of the domain layer
│   └── check-migrations.sh   # Every service's migrations on a fresh PostgreSQL
├── deploy/                   # Configuration of the local stack
│   ├── envoy/                # Gateway configuration
│   ├── keycloak/             # The wallet realm
│   └── postgres/             # Database bootstrap (one database + role per service)
├── docs/
│   ├── adr/                  # Architecture Decision Records
│   ├── architecture.md, sequences.md  # Diagrams of the services and of the sagas
│   ├── asyncapi.yaml         # The events as AsyncAPI, generated from the catalogue
│   ├── development.md        # Configuration, commands and layout of the repository
│   ├── events.md             # Event envelope, schemas and versioning
│   ├── fraud.md              # Fraud rules, their configuration and how a transfer is checked
│   ├── gateway.md, identity.md  # Envoy at the edge, Keycloak and the tokens
│   ├── images/               # Pictures of the docs
│   ├── ledger.md             # Ledger steps of a transfer, storage and the demo seed
│   ├── logging.md            # What the logs say, what they never say, and reading them in MongoDB
│   ├── lessons-learned.md    # What went wrong and what it taught
│   ├── notifications.md      # E-mails and how they are sent
│   ├── observability.md      # OpenTelemetry, the Datadog Agent, dashboards and monitors
│   ├── onboarding.md, temporal.md  # The onboarding saga, and its Temporal version
│   ├── requests.http         # Example requests
│   ├── testing.md            # Test layers, the suites against the stack and how to run them
│   └── transfers.md          # Transfer lifecycle, API and idempotency contract
├── Dockerfile                # One image definition, parameterised by SERVICE
├── docker-compose.yml
├── docker-compose.datadog.yml # Overlay: the Datadog Agent and the OTLP settings of the services
├── go.work
├── Makefile
└── README.md
```
