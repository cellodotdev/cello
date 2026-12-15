-- +goose Up
ALTER TABLE tasks
    ADD COLUMN namespace   text,    -- of the run's pipeline; NULL for tasks queued by POST /v1/tasks
    ADD COLUMN pipeline    text,    -- name of the run's pipeline
    ADD COLUMN batch_count integer; -- number of tasks of the stage

-- +goose Down
ALTER TABLE tasks DROP COLUMN batch_count, DROP COLUMN pipeline, DROP COLUMN namespace;
