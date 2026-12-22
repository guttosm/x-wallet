-- +goose Up
-- Transfers that did not reach a final state within the SLA of the saga. The transfer
-- service cannot compensate a transfer by itself, since the money is in the ledger: a stuck
-- transfer is sent to a person, once, with the state it was stuck in.
CREATE TABLE transfer_reviews (
    transfer_id  UUID        PRIMARY KEY REFERENCES transfers (id),
    status       TEXT        NOT NULL,
    requested_at TIMESTAMPTZ NOT NULL
);

-- The watchdog looks for transfers that are not final and have not moved for a while
CREATE INDEX transfers_in_flight_idx ON transfers (updated_at)
    WHERE status NOT IN ('COMPLETED', 'REJECTED', 'REVERSED');

-- +goose Down
DROP INDEX transfers_in_flight_idx;
DROP TABLE transfer_reviews;
