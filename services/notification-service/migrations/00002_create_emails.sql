-- +goose Up
-- Who to write to about an account: learnt from OnboardingCompleted. The demo users of
-- the realm (deploy/keycloak) are here from the start, on the accounts make seed opens.
CREATE TABLE recipients (
    account_id TEXT        PRIMARY KEY,
    name       TEXT        NOT NULL,
    email      TEXT        NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

INSERT INTO recipients (account_id, name, email, updated_at) VALUES
    ('acc-001', 'Alice Demo', 'alice@example.com', now()),
    ('acc-002', 'Bob Demo', 'bob@example.com', now()),
    ('acc-003', 'Carol Demo', 'carol@example.com', now());

-- Every e-mail, queued in the transaction of the event that asks for it. The pair
-- (event_id, recipient) is unique, so an event delivered again queues nothing more; a row is
-- claimed (SENDING) and committed before it is sent, so it is never sent twice.
CREATE TABLE emails (
    id          UUID        PRIMARY KEY,
    event_id    UUID        NOT NULL,
    kind        TEXT        NOT NULL,
    recipient   TEXT        NOT NULL,
    subject     TEXT        NOT NULL,
    html        TEXT        NOT NULL,
    status      TEXT        NOT NULL CHECK (status IN ('PENDING', 'SENDING', 'SENT', 'FAILED')),
    attempts    INTEGER     NOT NULL DEFAULT 0,
    last_error  TEXT        NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL,
    sent_at     TIMESTAMPTZ,
    UNIQUE (event_id, recipient)
);

CREATE INDEX emails_pending_idx ON emails (created_at) WHERE status = 'PENDING';

-- +goose Down
DROP TABLE emails;
DROP TABLE recipients;
