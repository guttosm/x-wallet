-- +goose Up
-- The balance of a customer account, kept next to the account so a debit does not add up its whole
-- history. It is a cache: the postings stay the source of truth (ADR-0012), only the trigger below
-- writes it, in the transaction of the posting, and the reconciliation compares it with them.
--
-- System accounts are left out on purpose. Every transfer posts to the transit account, so a
-- balance on its row would make every transfer of a currency wait for the one before it.
ALTER TABLE accounts ADD COLUMN balance BIGINT NOT NULL DEFAULT 0;

-- +goose StatementBegin
CREATE FUNCTION apply_posting_to_balance() RETURNS trigger AS $$
BEGIN
    UPDATE accounts
    SET balance = balance + CASE NEW.side WHEN 'CREDIT' THEN NEW.amount ELSE -NEW.amount END
    WHERE id = NEW.account_id AND type = 'CUSTOMER';

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

-- Created before the balances are filled in: it waits for the transactions that are writing postings
-- and holds new ones until this migration commits, so no posting is missed or counted twice.
CREATE TRIGGER postings_apply_to_balance
    AFTER INSERT ON postings
    FOR EACH ROW EXECUTE FUNCTION apply_posting_to_balance();

UPDATE accounts AS a
SET balance = b.balance
FROM account_balances AS b
WHERE b.account_id = a.id AND a.type = 'CUSTOMER' AND b.balance <> 0;

-- +goose Down
DROP TRIGGER postings_apply_to_balance ON postings;
DROP FUNCTION apply_posting_to_balance;
ALTER TABLE accounts DROP COLUMN balance;
