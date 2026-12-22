-- +goose Up
-- The state of each orchestrated saga (ADR-0011), kept by pkg/saga. The engine does not
-- know what an onboarding is: the steps are code, the progress is here.
CREATE TABLE saga_instances (
    saga_id        UUID        PRIMARY KEY,
    type           TEXT        NOT NULL,
    -- The index of the step being run, or being compensated
    current_step   INTEGER     NOT NULL CHECK (current_step >= 0),
    status         TEXT        NOT NULL CHECK (status IN ('RUNNING', 'COMPENSATING', 'COMPLETED', 'REJECTED', 'FAILED')),
    -- What the steps learnt on the way, such as the user id the identity step created
    data           JSONB       NOT NULL DEFAULT '{}',
    correlation_id TEXT        NOT NULL DEFAULT '',
    -- The step that failed and why, once one did
    failed_step    TEXT        NOT NULL DEFAULT '',
    failure_reason TEXT        NOT NULL DEFAULT '',
    -- How the saga ends once the compensations are done: REJECTED or FAILED
    failure_status TEXT        NOT NULL DEFAULT '',
    -- How many times the command of the current step was sent, and until when an answer is awaited
    attempts       INTEGER     NOT NULL DEFAULT 0,
    deadline_at    TIMESTAMPTZ,
    -- Optimistic concurrency: a change is written only if nobody changed the row since it was read
    version        INTEGER     NOT NULL DEFAULT 1,
    created_at     TIMESTAMPTZ NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL
);

-- The scheduler of the deadlines looks for the running sagas that waited too long
CREATE INDEX saga_instances_deadline_idx ON saga_instances (deadline_at)
    WHERE status IN ('RUNNING', 'COMPENSATING');

-- What happened to each saga, oldest first: the history of GET /onboardings/{id}
CREATE TABLE saga_history (
    id         BIGSERIAL   PRIMARY KEY,
    saga_id    UUID        NOT NULL REFERENCES saga_instances (saga_id),
    step       TEXT        NOT NULL,
    action     TEXT        NOT NULL,
    detail     TEXT        NOT NULL DEFAULT '',
    event_id   UUID,
    occurred_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX saga_history_saga_idx ON saga_history (saga_id, id);

-- +goose Down
DROP TABLE saga_history;
DROP TABLE saga_instances;
