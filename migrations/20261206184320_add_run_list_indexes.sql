-- +goose Up
-- Each index serves one filter combination of GET /v1/runs in its sort order (started_at DESC, id DESC).
CREATE INDEX runs_started_id_idx ON runs (started_at DESC, id DESC);
CREATE INDEX runs_pipeline_started_idx ON runs (pipeline_id, started_at DESC, id DESC);
CREATE INDEX runs_state_started_idx ON runs (state, started_at DESC, id DESC);
CREATE INDEX runs_pipeline_state_started_idx ON runs (pipeline_id, state, started_at DESC, id DESC);
DROP INDEX runs_started_idx;

-- +goose Down
CREATE INDEX runs_started_idx ON runs (started_at);
DROP INDEX runs_pipeline_state_started_idx;
DROP INDEX runs_state_started_idx;
DROP INDEX runs_pipeline_started_idx;
DROP INDEX runs_started_id_idx;
