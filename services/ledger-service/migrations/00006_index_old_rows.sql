-- +goose Up
-- The cleanup looks for rows that are past their retention. Rows are written in the order of time, so
-- a BRIN index finds them, and costs almost nothing to keep: a few pages, however long the table is.
CREATE INDEX outbox_published_idx ON outbox USING brin (published_at) WITH (autosummarize = on);
CREATE INDEX processed_messages_processed_idx ON processed_messages USING brin (processed_at) WITH (autosummarize = on);

-- +goose Down
DROP INDEX processed_messages_processed_idx;
DROP INDEX outbox_published_idx;
