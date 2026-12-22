-- +goose Up
-- Events are written here in the same transaction as the state change that produced them.
-- A relay publishes the pending rows to Kafka and stamps published_at.
CREATE TABLE outbox (
    id             UUID        PRIMARY KEY,
    aggregate_type TEXT        NOT NULL,
    aggregate_id   TEXT        NOT NULL,
    event_type     TEXT        NOT NULL,
    payload        JSONB       NOT NULL,
    headers        JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ
);

-- The relay only ever reads the rows that were not published yet
CREATE INDEX outbox_pending_idx ON outbox (created_at) WHERE published_at IS NULL;

-- Events of an aggregate are published in order: the relay checks that no earlier one is pending
CREATE INDEX outbox_pending_aggregate_idx ON outbox (aggregate_type, aggregate_id, created_at, id)
    WHERE published_at IS NULL;

-- +goose Down
DROP TABLE outbox;
