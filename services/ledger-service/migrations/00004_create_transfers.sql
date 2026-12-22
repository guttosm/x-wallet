-- +goose Up
-- What the ledger knows about each transfer of the saga. FraudApproved carries only the
-- transfer_id, so the accounts and the amount of a transfer are learned from TransferRequested
-- and kept here until the events of the saga ask for them. Rows are only added: the journal,
-- not this table, is the record of what was done about a transfer.
CREATE TABLE transfers (
    id                     UUID        PRIMARY KEY,
    source_account_id      TEXT        NOT NULL CHECK (char_length(source_account_id) BETWEEN 1 AND 64),
    destination_account_id TEXT        NOT NULL CHECK (char_length(destination_account_id) BETWEEN 1 AND 64),
    amount                 BIGINT      NOT NULL CHECK (amount > 0),
    currency               TEXT        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    requested_at           TIMESTAMPTZ NOT NULL,
    CHECK (source_account_id <> destination_account_id)
);

-- +goose Down
DROP TABLE transfers;
