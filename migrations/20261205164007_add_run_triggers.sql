-- +goose Up
ALTER TABLE runs
    ALTER COLUMN scheduled_at DROP NOT NULL,        -- NULL: started through the API
    ADD COLUMN input jsonb NOT NULL DEFAULT 'null', -- input of the first stage's task
    ADD COLUMN idempotency_key text,                -- Idempotency-Key of the request that started the run
    ADD CONSTRAINT runs_pipeline_idempotency_key UNIQUE (pipeline_id, idempotency_key);
-- +goose Down
DELETE FROM runs WHERE scheduled_at IS NULL;
ALTER TABLE runs
    DROP CONSTRAINT runs_pipeline_idempotency_key,
    DROP COLUMN idempotency_key,
    DROP COLUMN input,
    ALTER COLUMN scheduled_at SET NOT NULL;
