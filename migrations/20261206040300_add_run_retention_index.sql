-- +goose Up
CREATE INDEX runs_finished_idx ON runs (finished_at) WHERE state <> 'running';
CREATE INDEX tasks_bare_finished_idx ON tasks (finished_at) WHERE run_id IS NULL AND finished_at IS NOT NULL;

-- +goose Down
DROP INDEX tasks_bare_finished_idx;
DROP INDEX runs_finished_idx;
