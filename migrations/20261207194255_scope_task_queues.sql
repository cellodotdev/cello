-- +goose Up
-- A task queue is (namespace, pipeline, stage name) instead of the stage name alone (ADR-0013). Bare tasks
-- (POST /v1/tasks) keep a NULL tasks.namespace and the empty queue scope in stage_queues and task_claims.
-- Pauses and rate limit windows of pipeline queues start over at the upgrade: the old rows were keyed by the
-- stage name alone and cannot be assigned to a pipeline.

-- Tasks of runs from before task metadata existed have no scope; take it from their run's pipeline.
UPDATE tasks t SET namespace = p.namespace, pipeline = p.name
FROM runs r JOIN pipelines p ON p.id = r.pipeline_id
WHERE t.run_id = r.id AND t.namespace IS NULL;

-- A worker registered with a scope claims only the tasks of that pipeline.
ALTER TABLE workers
    ADD COLUMN scope_namespace text,
    ADD COLUMN scope_pipeline  text,
    ADD CONSTRAINT workers_scope_check CHECK ((scope_namespace IS NULL) = (scope_pipeline IS NULL));

ALTER TABLE stage_queues
    ADD COLUMN namespace text NOT NULL DEFAULT '',
    ADD COLUMN pipeline  text NOT NULL DEFAULT '',
    DROP CONSTRAINT stage_queues_pkey,
    ADD PRIMARY KEY (namespace, pipeline, name);

ALTER TABLE task_claims
    ADD COLUMN namespace text NOT NULL DEFAULT '',
    ADD COLUMN pipeline  text NOT NULL DEFAULT '';
DROP INDEX task_claims_name_idx;
CREATE INDEX task_claims_queue_idx ON task_claims (namespace, pipeline, name, claimed_at);

-- Serves the candidate query of a scoped worker; tasks_claim_idx still serves the unscoped one.
CREATE INDEX tasks_scoped_claim_idx ON tasks (namespace, pipeline, name, priority DESC, created_at, id) WHERE state = 'queued';

-- +goose Down
DROP INDEX tasks_scoped_claim_idx;

DROP INDEX task_claims_queue_idx;
CREATE INDEX task_claims_name_idx ON task_claims (name, claimed_at);
ALTER TABLE task_claims DROP COLUMN pipeline, DROP COLUMN namespace;

-- The scoped rows have no counterpart in the old key.
DELETE FROM stage_queues WHERE namespace <> '' OR pipeline <> '';
ALTER TABLE stage_queues
    DROP CONSTRAINT stage_queues_pkey,
    ADD PRIMARY KEY (name),
    DROP COLUMN pipeline,
    DROP COLUMN namespace;

ALTER TABLE workers
    DROP CONSTRAINT workers_scope_check,
    DROP COLUMN scope_pipeline,
    DROP COLUMN scope_namespace;
-- The backfill of tasks.namespace and tasks.pipeline is not undone.
