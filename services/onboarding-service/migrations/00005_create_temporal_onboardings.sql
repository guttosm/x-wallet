-- +goose Up
-- The onboardings that run on Temporal (docs/temporal.md). The workflow holds their
-- state; this table says which onboardings are Temporal's, so their answers are signalled to the
-- workflow instead of applied to the saga engine, and records how each one ended.
CREATE TABLE temporal_onboardings (
    onboarding_id UUID        PRIMARY KEY,
    status        TEXT        NOT NULL DEFAULT 'RUNNING',
    created_at    TIMESTAMPTZ NOT NULL,
    finished_at   TIMESTAMPTZ
);

-- The events an activity of a workflow wrote to the outbox, so a retried activity writes nothing more
CREATE TABLE temporal_sent_commands (
    activity_key  TEXT        PRIMARY KEY,
    onboarding_id UUID        NOT NULL,
    type          TEXT        NOT NULL,
    sent_at       TIMESTAMPTZ NOT NULL
);

-- +goose Down
DROP TABLE temporal_sent_commands;
DROP TABLE temporal_onboardings;
