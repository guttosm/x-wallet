-- +goose Up
-- A transfer, and the saga that carries it out. The state machine lives in the application,
-- the CHECK constraints only keep the table from holding a value that cannot exist.
CREATE TABLE transfers (
    id                     UUID        PRIMARY KEY,
    source_account_id      TEXT        NOT NULL,
    destination_account_id TEXT        NOT NULL,
    amount                 BIGINT      NOT NULL CHECK (amount > 0),
    currency               TEXT        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status                 TEXT        NOT NULL CHECK (status IN (
        'REQUESTED', 'FRAUD_APPROVED', 'DEBITED', 'COMPLETED', 'REJECTED', 'COMPENSATING', 'REVERSED'
    )),
    failure_reason         TEXT        NOT NULL DEFAULT '',
    -- Grows with every transition, so a writer can tell that someone else changed the row
    version                INTEGER     NOT NULL DEFAULT 1,
    created_at             TIMESTAMPTZ NOT NULL,
    updated_at             TIMESTAMPTZ NOT NULL,
    CHECK (source_account_id <> destination_account_id)
);

-- The timeline of a transfer: one row for every state it entered, oldest first.
-- Rows are only ever added. The first row has no from_status, it is the creation.
CREATE TABLE transfer_transitions (
    id          BIGSERIAL   PRIMARY KEY,
    transfer_id UUID        NOT NULL REFERENCES transfers (id),
    from_status TEXT,
    to_status   TEXT        NOT NULL,
    reason      TEXT        NOT NULL DEFAULT '',
    occurred_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX transfer_transitions_transfer_idx ON transfer_transitions (transfer_id, id);

-- +goose Down
DROP TABLE transfer_transitions;
DROP TABLE transfers;
