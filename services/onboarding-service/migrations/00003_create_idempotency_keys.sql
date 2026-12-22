-- +goose Up
-- Responses of requests that carried an Idempotency-Key. A request that repeats a key
-- gets the stored response instead of running again. The row is written in the same
-- transaction as the effects of the request, so it exists if and only if they do.
CREATE TABLE idempotency_keys (
    scope        TEXT        NOT NULL DEFAULT '',
    key          TEXT        NOT NULL,
    request_hash TEXT        NOT NULL,
    status       INTEGER     NOT NULL,
    response     BYTEA       NOT NULL,
    headers      JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, key)
);

-- Expired keys are deleted by range
CREATE INDEX idempotency_keys_expires_idx ON idempotency_keys (expires_at);

-- +goose Down
DROP TABLE idempotency_keys;
