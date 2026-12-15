-- +goose Up
CREATE INDEX tasks_open_idx ON tasks (run_id, stage_index) WHERE state IN ('queued', 'assigned');

-- +goose Down
DROP INDEX tasks_open_idx;
