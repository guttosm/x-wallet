-- +goose Up
-- The decision the fraud check took on a transfer. There is one for each transfer and it never
-- changes: the primary key is what makes a transfer that is announced twice be decided once.
CREATE TABLE fraud_decisions (
    transfer_id  UUID        PRIMARY KEY,
    -- The source account, the one the rules are applied to
    account_id   TEXT        NOT NULL,
    amount       BIGINT      NOT NULL CHECK (amount > 0),
    currency     TEXT        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status       TEXT        NOT NULL CHECK (status IN ('APPROVED', 'REJECTED')),
    -- The rule that rejected the transfer, and the reason that was published with the rejection
    rule         TEXT        NOT NULL DEFAULT '',
    reason       TEXT        NOT NULL DEFAULT '',
    -- When the transfer was requested, which is the moment the rules are evaluated at
    requested_at TIMESTAMPTZ NOT NULL,
    decided_at   TIMESTAMPTZ NOT NULL,
    CHECK ((status = 'REJECTED') = (rule <> '')),
    CHECK ((status = 'REJECTED') = (reason <> ''))
);

-- The velocity rule counts the approved transfers of an account around a moment
CREATE INDEX fraud_decisions_velocity_idx ON fraud_decisions (account_id, requested_at)
    WHERE status = 'APPROVED';

-- How much each account was allowed to send on each day, in each currency. A row is added to in
-- the transaction that approves a transfer, so it always agrees with fraud_decisions.
CREATE TABLE daily_totals (
    account_id     TEXT        NOT NULL,
    day            DATE        NOT NULL,
    currency       TEXT        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    total_amount   BIGINT      NOT NULL CHECK (total_amount > 0),
    transfer_count INTEGER     NOT NULL CHECK (transfer_count > 0),
    updated_at     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (account_id, day, currency)
);

-- +goose Down
DROP TABLE daily_totals;
DROP TABLE fraud_decisions;
