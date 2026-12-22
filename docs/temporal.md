# Temporal

The onboarding runs on our saga engine by default. The same onboarding also runs as a Temporal workflow, to compare the two ([ADR-0016](adr/0016-own-saga-engine-vs-temporal.md)):

```bash
curl -X POST 'localhost:8000/onboardings?engine=temporal' \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" \
  -d '{"name":"Maria Silva","email":"maria@example.com","cpf":"52998224725"}'
```

`GET /onboardings/{id}` answers the same way for both, with `"engine": "saga"` or `"engine": "temporal"`. The Temporal UI shows each workflow, its history, timers and pending activities: <http://localhost:8233>.

## The server

Compose runs the dev server of the Temporal CLI (`temporalio/temporal`): one process with the server and the UI, its state in a SQLite file on the `temporal-data` volume. It listens on `localhost:7233` (gRPC) and `localhost:8233` (UI). The onboarding-service connects when `TEMPORAL_ADDRESS` is set (`temporal:7233` in Compose, namespace `TEMPORAL_NAMESPACE`, default `default`), waits for it at start as for Kafka, and includes it in `/readyz`. Without the setting, `?engine=temporal` is refused with 422.

## The workflow

`internal/temporal` in the onboarding-service. The worker runs in the service itself, on the task queue `onboarding`.

```
POST ?engine=temporal ── row in temporal_onboardings (request tx) ── commit ── start workflow "Onboarding"
                                                                              │
  workflow:  Send(VerifyCustomer) → wait signal ─▶ Send(ProvisionIdentity) → wait ─▶ Send(CreateWallet) → wait ─▶ Send(OnboardingCompleted)
                │ activity: outbox             ▲                                                         │ refused or silent
                ▼                              │ signal "answer"                                         ▼
           kyc / identity / wallet ── answer on Kafka ── consumer of the service ──┘        Send(DeprovisionIdentity) → wait → Send(OnboardingFailed)
```

- **Commands** are written to the outbox by the activity `Send`, like every event of the service. An activity can be retried after it succeeded, so each one is recorded by workflow run and activity id in `temporal_sent_commands`, in the same transaction: a retry writes nothing, and the customer is never welcomed twice.
- **Answers** come back on the same topics as for the saga engine. The consumer checks `temporal_onboardings`: an onboarding that runs on Temporal gets the answer as the signal `answer` (type, event id, ids, reason); any other goes to the saga engine. A signal to a workflow that already ended is dropped, as the engine drops a late answer.
- **Deadlines** are Temporal timers: a step waits `ONBOARDING_STEP_TIMEOUT`, its command is sent again, up to `ONBOARDING_MAX_ATTEMPTS` times. A silent IDENTITY or WALLET step undoes the login, since the command may have worked without its answer arriving, as the engine does.
- **Duplicates** and answers no step waits for are ignored, by event id and type.
- **State** is the query `state`: status, current step, ids and the history in the actions of `saga_history`. GET reads it, for a running or an ended workflow.
- **Ending**: the activity `Finish` records the status in `temporal_onboardings` and counts the onboarding in `saga.*` with `saga_type:onboarding_temporal`, once. The Sagas dashboard shows it next to `onboarding`.

### Gaps compared with the engine

- Starting is a dual write: the row commits, then the workflow starts, with three attempts. If Temporal refuses all of them, the onboarding stays registered without a workflow and GET answers 503. The engine writes its state and first command in one transaction and has no such gap.
- Admin resume and cancel are for the engine. For a workflow, use the UI or `temporal workflow signal|cancel|reset`.

## Tests

- `internal/temporal/workflow_test.go`: the workflow in Temporal's test environment, with simulated time and mocked activities. It covers completion, KYC rejection, a refused identity, a wallet failure with compensation, a silent step resent three times then undone, a late answer after a resend, and duplicate or stray answers.
- `tests/e2e`: `TestTemporalOnboarding` runs completion, rejection and compensation on the Compose stack, against the real KYC, identity (Keycloak) and wallet services.
