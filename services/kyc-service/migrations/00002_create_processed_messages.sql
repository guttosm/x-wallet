-- +goose Up
-- A consumer records every event it handled in this table, in the same transaction as the
-- effects of the event. The primary key turns a redelivered event into a no-op.
CREATE TABLE processed_messages (
    consumer     TEXT        NOT NULL,
    event_id     UUID        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

-- +goose Down
DROP TABLE processed_messages;
