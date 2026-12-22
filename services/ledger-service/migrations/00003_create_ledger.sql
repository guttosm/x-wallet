-- +goose Up
-- The chart of accounts. Customer accounts hold the money of the wallets; system accounts are
-- the other side of the entries that bring money in or out of the ledger, like the transit
-- account that holds a transfer between its debit and its credit.
CREATE TABLE accounts (
    id         TEXT        PRIMARY KEY CHECK (char_length(id) BETWEEN 1 AND 64),
    type       TEXT        NOT NULL CHECK (type IN ('CUSTOMER', 'SYSTEM')),
    status     TEXT        NOT NULL CHECK (status IN ('ACTIVE', 'BLOCKED')),
    currency   TEXT        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    created_at TIMESTAMPTZ NOT NULL,
    -- Lets a posting reference (id, currency), so it cannot be in another currency than its account
    UNIQUE (id, currency)
);

-- A movement of money: two or more postings that sum to zero, written as one entry.
CREATE TABLE journal_entries (
    id                UUID        PRIMARY KEY,
    -- The saga and the step that produced the entry. A redelivered event finds its entry already
    -- here and posts nothing. Empty for entries outside a saga. The seed deposits use the pair
    -- as their idempotency key: a fixed id per account and the step SEED.
    saga_id           UUID,
    step              TEXT,
    description       TEXT        NOT NULL DEFAULT '',
    -- The entry this one undoes, when it is a compensation. The old entry stays.
    reverses_entry_id UUID        REFERENCES journal_entries (id),
    created_at        TIMESTAMPTZ NOT NULL,
    UNIQUE (saga_id, step),
    CHECK ((saga_id IS NULL) = (step IS NULL)),
    CHECK (step IS NULL OR step <> '')
);

-- One side of an entry: a debit takes money out of an account, a credit puts it in.
CREATE TABLE postings (
    id         BIGSERIAL PRIMARY KEY,
    entry_id   UUID      NOT NULL REFERENCES journal_entries (id),
    account_id TEXT      NOT NULL,
    currency   TEXT      NOT NULL,
    side       TEXT      NOT NULL CHECK (side IN ('DEBIT', 'CREDIT')),
    amount     BIGINT    NOT NULL CHECK (amount > 0),
    FOREIGN KEY (account_id, currency) REFERENCES accounts (id, currency)
);

-- The balance and the statement of an account are read from its postings
CREATE INDEX postings_account_idx ON postings (account_id, id);
CREATE INDEX postings_entry_idx ON postings (entry_id);

-- The balance of an account is derived, never stored: its credits minus its debits.
CREATE VIEW account_balances AS
SELECT a.id AS account_id,
       a.currency,
       COALESCE(SUM(CASE p.side WHEN 'CREDIT' THEN p.amount ELSE -p.amount END), 0)::BIGINT AS balance
FROM accounts a
LEFT JOIN postings p ON p.account_id = a.id
GROUP BY a.id, a.currency;

-- The application only writes balanced entries; the database checks each entry again when the
-- transaction commits, so no bug can create or destroy money. The trigger on journal_entries
-- catches the entry nobody posted to; the one on postings re-checks the entry of every new row.
-- +goose StatementBegin
CREATE FUNCTION check_entry_balance() RETURNS trigger AS $$
DECLARE
    entry      UUID;
    unbalanced TEXT;
    sides      INTEGER;
BEGIN
    IF TG_TABLE_NAME = 'journal_entries' THEN
        entry := NEW.id;
    ELSE
        entry := NEW.entry_id;
    END IF;

    SELECT currency INTO unbalanced
    FROM postings
    WHERE entry_id = entry
    GROUP BY currency
    HAVING SUM(CASE side WHEN 'CREDIT' THEN amount ELSE -amount END) <> 0
    LIMIT 1;

    IF unbalanced IS NOT NULL THEN
        RAISE EXCEPTION 'journal entry % does not balance in %', entry, unbalanced;
    END IF;

    SELECT count(*) INTO sides FROM postings WHERE entry_id = entry;
    IF sides < 2 THEN
        RAISE EXCEPTION 'journal entry % has fewer than two postings', entry;
    END IF;

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE CONSTRAINT TRIGGER journal_entries_balance
    AFTER INSERT ON journal_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION check_entry_balance();

CREATE CONSTRAINT TRIGGER postings_balance
    AFTER INSERT ON postings
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION check_entry_balance();

-- The ledger is append-only. A mistake or a compensation is a new entry that reverses the old
-- one, so the history keeps what happened and what was done about it.
-- +goose StatementBegin
CREATE FUNCTION refuse_change() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'the ledger is append-only: % on % is not allowed', TG_OP, TG_TABLE_NAME;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER journal_entries_append_only
    BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION refuse_change();

CREATE TRIGGER postings_append_only
    BEFORE UPDATE OR DELETE ON postings
    FOR EACH ROW EXECUTE FUNCTION refuse_change();

-- +goose Down
DROP TRIGGER postings_append_only ON postings;
DROP TRIGGER journal_entries_append_only ON journal_entries;
DROP FUNCTION refuse_change;
DROP TRIGGER postings_balance ON postings;
DROP TRIGGER journal_entries_balance ON journal_entries;
DROP FUNCTION check_entry_balance;
DROP VIEW account_balances;
DROP TABLE postings;
DROP TABLE journal_entries;
DROP TABLE accounts;
