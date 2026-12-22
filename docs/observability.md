# Observability

The services report with OpenTelemetry and know nothing of the backend. Locally the backend is
Datadog: the Datadog Agent receives OTLP and forwards traces, metrics and the container logs.
Replacing it means pointing `OTEL_EXPORTER_OTLP_ENDPOINT` somewhere else; no code changes.

```
services ──OTLP/gRPC──▶ Datadog Agent ──▶ Datadog (APM, metrics, logs)
   │ stdout (JSON logs)      ▲   ▲
   └──────────────────────────┘   └── checks: containers, PostgreSQL, Kafka consumer lag
```

## Running it

```bash
# Once, in your shell profile or as user environment variables. Never commit them.
export DD_API_KEY=...          # Organization settings → API keys
export DD_SITE=datadoghq.com   # the site in the URL of your account, e.g. us5.datadoghq.com

make up-datadog                # the stack plus the Agent
make seed                      # demo accounts
```

The dashboards and monitors described below are managed with Terraform outside this repository.

`make up-datadog` runs Compose with `docker-compose.yml` and `docker-compose.datadog.yml`. Any
other Compose command must use both files too, or it recreates containers without the Datadog
settings: a `docker compose run` with the base file alone takes the labels off Kafka and
PostgreSQL. The simplest way is to set it once for the shell:

```bash
export COMPOSE_FILE=docker-compose.yml:docker-compose.datadog.yml   # Windows: use ; as separator
```

The test suites in `tests/` call Compose and follow `COMPOSE_FILE` as well.

`DD_ENV` (default `local`) and `DD_VERSION` (default `dev`) set the `env` and `version` tags.

## What is sent

| Signal | Where it comes from | Datadog |
|---|---|---|
| Traces | `otelgin` (HTTP), the producer and consumer spans of the outbox relay and the Kafka subscriber, a pgx tracer for SQL | APM, service map |
| HTTP metrics | `otelgin`: `http.server.request.duration` by route and status | distribution, plus `.count` |
| Saga metrics | `saga.started`, `saga.completed`, `saga.compensated`, `saga.failed` by `saga_type` (and `reason`), `saga.duration` | counts and a distribution |
| Fraud | `fraud.decisions` by `outcome` and `rule` | count |
| Delivery | `outbox.pending`, `outbox.lag` by service; `messaging.dlq.size` by topic | gauges |
| Ledger | `ledger.reconciliation.*`: runs by outcome, postings sum, unexplained transit, sagas in flight and stuck | gauges and count |
| Go runtime | `go.memory.used`, `go.goroutine.count` and the rest of the runtime instrumentation | gauges |
| Logs | stdout of every container, JSON | Logs, linked to traces by `dd.trace_id` |
| Infrastructure | Agent checks: containers, `postgres`, `kafka_consumer` | `container.*`, `postgresql.*`, `kafka.consumer_lag` |

The service, env and version of traces and metrics come from the OpenTelemetry resource
(`service.name`, `deployment.environment`, `service.version`); the ones of logs from the
container labels in the overlay.

Counters are recorded only after the transaction of the change commits (`pkg/aftercommit`), so a
retried event, a duplicate or a replayed request is never counted twice. SQL spans exist only
inside a trace: the outbox relay and the reconciliation job poll the database several times a
second and would otherwise send a one-span trace each time. Statements are reported without their
arguments.

## Following one saga

A transfer is one trace, from `POST /transfers` to its last event, across the three services,
compensations included: the outbox stores the trace context of the change with each event, the
relay publishes it under a producer span, and each consumer continues it.

Every response carries the trace in `X-Trace-ID`:

```bash
curl -si -X POST localhost:8081/transfers -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $(uuidgen)" -d '{"from":"acc-001","to":"acc-blocked","amount":100,"currency":"BRL"}' \
  | grep -i x-trace-id
```

Search that id in APM → Traces. The logs of each span are under its Logs tab.

## Dashboards and monitors

Two dashboards and six monitors watch the wallet. They are not part of this repository; the metrics
they read are the ones above.

- **X Wallet · Sagas**: sagas started and how they ended, completion rate, duration
  percentiles, why sagas failed or were compensated, fraud decisions by rule, outbox, dead
  letters and consumer lag, the reconciliation of the ledger, and the state of the monitors.
- **X Wallet · Infrastructure**: HTTP traffic, errors and latency by route, Go runtime,
  containers, PostgreSQL and Kafka.

| Monitor | Fires when | Means |
|---|---|---|
| Messages in a dead-letter topic | `messaging.dlq.size` > 0 | A saga event was given up on: that saga did not move |
| Transfers stuck between debit and credit | `ledger.reconciliation.stuck_sagas` > 0 | Money sits in transit longer than `RECONCILIATION_STUCK_AFTER` |
| Outbox events not published | `outbox.lag` > 30 s (warning at 10 s) | A service cannot reach Kafka; its events wait safely |
| Ledger reconciliation diverged | any diverged pass | The books do not balance and money may have been created or lost, or the cached balance of an account is wrong. `check` in the log says which |
| Consumer group falling behind | `kafka.consumer_lag` > 1000 (warning at 100) | A consumer is down or slower than the traffic |
| Sagas slower than their objective | p95 of `saga.duration` > 5 s | Look at the lag and the slowest traces |

## Pitfalls met on the way

- **The Agent needs the host PID namespace.** It reads processes from the mounted `/proc` of the
  host; in its own PID namespace it cannot find itself there, and its OTLP pipeline fails to start
  with "failed to register process metrics: process does not exist". The overlay sets `pid: host`.
- **Docker Desktop with 4 GB.** Building the eight images at once next to Kafka and the Agent
  can get containers killed for memory (exit code 137). Build first, one image at a time
  (`docker compose build <service>`), then start. Kafka's heap is capped at 512 MB.
- **After the Agent restarts,** the services take up to about a minute and a half to reconnect:
  gRPC keeps dialing the old address of the container until it resolves the name again. They log
  "OpenTelemetry export failed" meanwhile, and nothing else is affected.
- **Recreating Kafka used to lose every topic.** Its data now lives in the volume
  (`KAFKA_LOG_DIRS`); before that, a recreated container came back empty.
