-- +goose Up
-- Serves the per-pipeline "last successful run" gauge without scanning the runs table.
CREATE INDEX runs_last_success_idx ON runs (pipeline_id, finished_at DESC) WHERE state = 'succeeded';

-- +goose Down
DROP INDEX runs_last_success_idx;
