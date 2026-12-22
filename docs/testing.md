# Testing

Every test is table-driven where there is more than one case, and runs in parallel unless it
says why it cannot. There are three layers: the tests of each module, which `go test` runs; the
integration tests, which need Docker for Testcontainers; and the suites under `tests/`, which run
against the docker-compose stack.

| Command | What runs | Needs |
|---|---|---|
| `make test-short` | Unit tests of every module | Go |
| `make test` | Every test of every module, with coverage | Docker |
| `make test-domain` | Unit tests of `internal/entity` in each service; fails under 80% coverage | Go |
| `make test-e2e` | End-to-end suite, `tests/e2e` | Docker |
| `make test-chaos` | Chaos suite, `tests/chaos` | Docker |
| `make test-load` | Load test with k6, `tests/load` | Docker |

## Tests of the modules

### Domain

The entities of each service (`internal/entity`) hold the state machines, the fraud rules and the
invariants of the ledger. Their tests are table-driven, with property tests next to them
(`*_property_test.go`) that check the invariants over generated inputs, from a fixed seed: any
run of saga events keeps a transfer on the paths of its state machine, a transfer is rejected by
the first fraud rule it breaks, an accepted journal entry balances in every currency, and a
reversal nets to zero with the entry it reverses. `scripts/domain-coverage.sh` fails when one of the packages is covered under 80%;
run it with `make test-domain`. CI runs the unit, integration and end-to-end tests; the chaos and load suites run locally.

### Integration

`pkg/integration` runs the messaging packages together against real PostgreSQL and Kafka, wired
the way the services wire them:

- `relay_integration_test.go`: the outbox relay, with one and two replicas, publishes only
  committed events, each once, each aggregate in order.
- `consumer_integration_test.go`: the retry policy and the dead-letter topics in front of the
  inbox; an event redelivered after a crash is applied once; a message whose handler failed is
  delivered again when the consumer restarts.
- `saga_integration_test.go`: one step of a saga across two services, each with its own database,
  outbox and topic, with every request published twice.

The repositories of each service are tested against PostgreSQL in their own packages
(`internal/postgres`).

`pkg/testutil` holds what these tests share. One PostgreSQL container serves every test binary of
a `go test` run, with a database per test; `KafkaBrokers` starts one broker per binary. On Windows
it sets `DOCKER_HOST` to the Docker Desktop pipe when it is not set, see `pkg/testutil/docker.go`.

### Duplicates

`duplicate_test.go` in the consumers of the three services and in the transfer API delivers each
event, or sends each request, once, takes a snapshot of the whole database
(`testutil.Snapshot`: every row of every table), and then repeats it: the same message in a row,
the same message at once, and the same content under new event ids. The same message must leave
the database exactly as it was; under new event ids only the inbox may grow, by one row each
(`testutil.AssertOnlyTableGrew`). The transfer API does the same with a repeated
Idempotency-Key, in order and concurrently, and with the key reused for another request.

## Suites against the stack

The suites in `tests/` are one Go module, each behind a build tag, so a plain `go test` never runs
them. They share `tests/stack`, which drives the stack from a test: it starts the services with
the settings a suite needs, seeds the demo accounts, stops, kills and pauses containers, calls the
transfer and ledger APIs, and checks that the books are sound (`SoundBooks`: the postings of each
currency sum to zero, no saga is in flight, every transit account and every outbox is empty, and
the reconciliation job logged no divergence).

Each suite starts the stack itself with `docker compose up -d`, so images that do not exist yet are
built in its start timeout. On a slow machine build them first with `docker compose build`. When a
suite ends it starts the stack again with the default settings.

### End-to-end

`tests/e2e` runs the transfer saga through the HTTP APIs: the happy path, each fraud rule, a
source with no money or no account, and each way a destination can fail (blocked, another
currency, missing), plus the Idempotency-Key. Each case checks the final state, the reason, the
timeline, and what the statement of each account shows for that transfer.

The fraud rules remember what each account did, and the seeded accounts are the same on every
run, so the suite starts the fraud-service with limits of its own (`tests/e2e/main_test.go`). The
tests run in parallel: an account whose balance a test asserts belongs to that test alone, and a
test that takes money from a seeded account gives it back.

The onboarding saga is covered next to it, in `onboarding_saga_test.go`: completion, a customer the
KYC check rejects, and a wallet failure that disables the login again. The same paths run on Temporal.

### Chaos

`tests/chaos` takes part of the stack down while transfers run, brings it back, and checks that
every transfer ends as it should, that exactly the completed ones moved money, and that the books
are sound:

- `TestServiceDownMidSaga`: the ledger-service killed and stopped, the fraud-service killed, the
  transfer-service killed. Transfers keep coming while the service is down, unless it is the one
  that takes them.
- `TestBrokerUnavailable`: Kafka paused and stopped. The API keeps accepting transfers and the
  outbox keeps every event; no saga moves; once Kafka is back every event is published and no
  outbox is left with one.
- `TestFlakyFraudCheck`: the fraud check made slow and unreliable on purpose (200 ms and one check
  in five failing). The retries absorb it: every saga converges and none is dead-lettered.

After a kill, the sagas wait about 45 seconds before they move again: the dead member keeps its
partitions until Kafka expires its session (`session.timeout.ms`, 45 s by default). A graceful
stop leaves the group at once and recovers in a few seconds.

The tests stop containers every other test uses, so they run one at a time and never alongside
another suite.

### Load

`tests/load` runs `transfers.js` in the `grafana/k6` image. It starts transfers at a constant rate
between the seeded accounts, in a ring, and follows each one to its final state: `saga_duration`
is the time from `POST /transfers` to `COMPLETED`, `REJECTED` or `REVERSED`. The run fails when
the p95 of that time is over the threshold, fewer than 99% of the sagas complete, a saga does not
end within a minute, or 1% of the requests fail. Then the books must be sound.

| Variable | Default | |
|---|---|---|
| `LOAD_RATE` | 20 | Transfers started per second |
| `LOAD_DURATION` | 1m | How long transfers are started |
| `LOAD_P95_MS` | 5000 | Threshold of the p95 of `saga_duration`, in milliseconds |

On a laptop running the whole stack in Docker Desktop, 20 transfers a second for 30 seconds gave
a p95 of 726 ms (p50 525 ms, max 934 ms), with every saga completed.
