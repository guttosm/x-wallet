-- +goose Up
-- The wallets of the customers. One per onboarding, so a CreateWallet sent again opens
-- nothing twice. The money is in the ledger, in the account named here.
CREATE TABLE wallets (
    id            UUID        PRIMARY KEY,
    onboarding_id UUID        NOT NULL UNIQUE,
    user_id       TEXT        NOT NULL,
    account_id    TEXT        NOT NULL UNIQUE,
    currency      TEXT        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status        TEXT        NOT NULL CHECK (status IN ('ACTIVE', 'BLOCKED')),
    block_reason  TEXT        NOT NULL DEFAULT '',
    version       INTEGER     NOT NULL DEFAULT 1,
    created_at    TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL
);

-- +goose Down
DROP TABLE wallets;
