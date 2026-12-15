-- +goose Up
-- NULL: not reconciled since this migration; every pipeline is reconciled again at startup.
ALTER TABLE pipelines
    ADD COLUMN accepted boolean,
    ADD COLUMN accepted_reason text,
    ADD COLUMN accepted_message text;

-- +goose Down
ALTER TABLE pipelines
    DROP COLUMN accepted,
    DROP COLUMN accepted_reason,
    DROP COLUMN accepted_message;
