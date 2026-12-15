-- +goose Up
ALTER TABLE pipelines ADD COLUMN next_run_at timestamptz; -- NULL: no valid schedule
CREATE INDEX pipelines_next_run_idx ON pipelines (next_run_at) WHERE next_run_at IS NOT NULL;

CREATE TABLE runs (
    id            uuid PRIMARY KEY DEFAULT uuidv7(),
    pipeline_id   uuid NOT NULL REFERENCES pipelines (id) ON DELETE CASCADE,
    scheduled_at  timestamptz NOT NULL,   -- the cron time this run was started for
    state         text NOT NULL DEFAULT 'running' CHECK (state IN ('running', 'succeeded', 'failed')),
    stages        jsonb NOT NULL,         -- spec.stages copied when the run started
    stage_index   integer NOT NULL DEFAULT 0, -- stage whose tasks are running or about to be queued
    error_message text,
    started_at    timestamptz NOT NULL DEFAULT now(),
    finished_at   timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    UNIQUE (pipeline_id, scheduled_at)
);
CREATE INDEX runs_running_idx ON runs (pipeline_id) WHERE state = 'running';
CREATE INDEX runs_started_idx ON runs (started_at);

ALTER TABLE tasks
    ADD COLUMN run_id uuid REFERENCES runs (id) ON DELETE CASCADE, -- NULL: queued by POST /v1/tasks
    ADD COLUMN stage_index integer,
    ADD COLUMN batch_index integer,
    ADD CONSTRAINT tasks_run_stage_batch_key UNIQUE (run_id, stage_index, batch_index),
    ADD CONSTRAINT tasks_run_fields_check CHECK ((run_id IS NULL) = (stage_index IS NULL) AND (run_id IS NULL) = (batch_index IS NULL));
-- +goose Down
ALTER TABLE tasks DROP COLUMN run_id, DROP COLUMN stage_index, DROP COLUMN batch_index;
DROP TABLE runs;
DROP INDEX pipelines_next_run_idx;
ALTER TABLE pipelines DROP COLUMN next_run_at;
