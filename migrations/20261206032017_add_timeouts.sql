-- +goose Up
ALTER TABLE tasks
    ADD COLUMN timeout_ms bigint,     -- the stage's timeout when it was queued
    ADD COLUMN deadline   timestamptz; -- set by the claim while the task is assigned
CREATE INDEX tasks_deadline_idx ON tasks (deadline) WHERE state = 'assigned' AND deadline IS NOT NULL;

ALTER TABLE runs
    ADD COLUMN timeout_ms bigint,     -- the pipeline's runTimeout when the run started
    ADD COLUMN deadline   timestamptz;

-- +goose Down
ALTER TABLE runs DROP COLUMN deadline, DROP COLUMN timeout_ms;
DROP INDEX tasks_deadline_idx;
ALTER TABLE tasks DROP COLUMN deadline, DROP COLUMN timeout_ms;
