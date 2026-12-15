-- +goose Up
ALTER TABLE tasks ADD COLUMN max_parallel integer; -- the stage's maxParallel when it was queued; NULL: unlimited
CREATE INDEX tasks_assigned_name_idx ON tasks (name) WHERE state = 'assigned';

-- One row per stage queue (task name) that has had a limited task. Claims of a limited queue lock its
-- row, so that the limit holds across workers and orchestrator replicas.
CREATE TABLE stage_queues (
    name text PRIMARY KEY
);

-- +goose Down
DROP TABLE stage_queues;
DROP INDEX tasks_assigned_name_idx;
ALTER TABLE tasks DROP COLUMN max_parallel;
