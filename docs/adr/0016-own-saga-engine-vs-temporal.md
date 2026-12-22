# ADR-0016: Keep our saga engine for onboarding; Temporal as a measured alternative

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

The onboarding is an orchestrated saga ([ADR-0011](0011-choreography-for-transfers-orchestration-for-onboarding.md)) run by our own engine, `pkg/saga`: the state of each saga in PostgreSQL (`saga_instances`, `saga_history`), one transaction per move with the inbox and the outbox, deadlines checked by a loop, optimistic versions for concurrent answers.

Temporal is the established way to run such processes: a workflow is ordinary code, and the server keeps its event history, its timers and its retries. To decide on evidence rather than taste, the same onboarding was built on Temporal and runs next to the engine: `POST /onboardings?engine=temporal` ([temporal.md](../temporal.md)). Both send the same commands through the same outbox, are answered by the same KYC, identity and wallet services, and pass the same end-to-end tests.

## What was measured

On the Compose stack of one laptop (Docker VM of 4 GB), 30 onboardings per engine, 5 at a time, each timed from the request to its final state, twice per engine:

| | Saga engine | Temporal |
|---|---|---|
| Completed | 60/60 | 60/60 |
| p50 | 1.28 s, 1.33 s | 1.68 s, 1.75 s |
| p95 | 2.06 s, 1.88 s | 2.23 s, 2.36 s |
| Extra memory | none: in the service | Temporal dev server 140–165 MiB |

Temporal adds about 0.4 s per onboarding at the median: every step is an activity task scheduled through the server and an answer delivered as a signal, where the engine moves in one database transaction. Both are far below what a person filling in a sign-up form notices. Most of either figure is the steps themselves, such as the 200 ms of the mock KYC and the calls to Keycloak.

| Code, without blank lines and comments | Saga engine | Temporal |
|---|---|---|
| Engine | `pkg/saga`: 641 lines, 500 of tests | none to write |
| The onboarding | `definition.go`: 141 lines | workflow 275, activities 92 |
| Glue | none | 150: start after commit, route answers as signals, query for GET |
| Tests of the process | engine and service tests against PostgreSQL | 173 lines, simulated time, no database |

## Comparison

**Correctness.** Both are exactly-once in effect, by different means. The engine writes the state, the history and the next command in the transaction that consumes the answer, so a crash leaves all or nothing. Temporal's history is in another system, so two gaps had to be closed by hand:

- The start of an onboarding is a dual write: the request commits its row, then the workflow is started. If Temporal refuses every start, the onboarding is registered without a workflow.
- An activity can be retried after its effect, so commands are recorded by activity id in the transaction of the outbox. Without that, a retry would welcome the customer twice.

The engine needed neither.

**Expressiveness.** The workflow reads as the process: steps, a loop for resends, a compensation in plain Go. The engine's definition is declarative and shorter, but anything outside its model (a parallel step, a human approval that waits for days, a sub-process) means changing `pkg/saga`. On Temporal it is code: a timer, a signal or a child workflow.

**Observability.** The engine's state is SQL: `saga_instances` and `saga_history` are queried, joined and dashboarded with what we already run. Temporal gives a UI with the full event history of each workflow, its pending activities and its timers, and replay of a workflow for debugging. Neither saw what the other did not: both report `saga.*` metrics, by `saga_type`, to the same Datadog dashboard.

**Operations.** The engine is the service and its database. Temporal is another stateful system to run, upgrade, back up and secure: in production its own cluster (frontend, history, matching, workers) on Cassandra or PostgreSQL with Elasticsearch for visibility, or Temporal Cloud at a cost per action. Workflow code must stay deterministic and be versioned (`workflow.GetVersion`) as it changes while workflows are running: a deploy can break workflows already in flight in a way a database migration cannot.

**Testing.** Temporal's test environment is the best part: time is simulated, so the three-attempt timeout path runs in milliseconds, and no database is needed. The engine is tested against a real PostgreSQL, which is slower but also checks the SQL.

## Decision

**The onboarding stays on our saga engine.** With four steps, one compensation and answers that arrive through Kafka anyway, the engine keeps its state in the same transaction as the outbox and the inbox. That consistency had to be added back around Temporal, and running a Temporal cluster costs more than the engine does.

**The Temporal version stays**, behind `TEMPORAL_ADDRESS` and `?engine=temporal`, as the measured alternative and as the path for what would outgrow the engine. Move a process to Temporal when it needs any of:

- long waits on people, such as manual document review over days;
- parallel branches or sub-processes;
- many processes of different shapes, where writing them as code beats extending a declarative engine.

## Consequences

- Two implementations of one process to keep in step. The end-to-end tests run every path on both engines, so they cannot drift silently.
- The Temporal path has the start gap described above. It is documented, it answers 503 rather than inventing a state, and it is acceptable for an alternative. It would need an outbox-style start (a relay that starts registered workflows) before carrying real traffic.
- Admin resume and cancel exist for the engine only. On Temporal the equivalent is the Temporal UI or CLI: signal, cancel or reset a workflow.
