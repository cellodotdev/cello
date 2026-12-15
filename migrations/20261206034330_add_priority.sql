-- +goose Up
ALTER TABLE runs ADD COLUMN priority integer NOT NULL DEFAULT 0;  -- -100 to 100; higher is claimed first
ALTER TABLE tasks ADD COLUMN priority integer NOT NULL DEFAULT 0; -- the run's priority when the stage was queued

-- Replaces tasks_queued_idx: the claim orders by priority first, so an index without it would need a sort.
CREATE INDEX tasks_claim_idx ON tasks (name, priority DESC, created_at, id) WHERE state = 'queued';
DROP INDEX tasks_queued_idx;

-- +goose Down
CREATE INDEX tasks_queued_idx ON tasks (name, created_at, id) WHERE state = 'queued';
DROP INDEX tasks_claim_idx;
ALTER TABLE tasks DROP COLUMN priority;
ALTER TABLE runs DROP COLUMN priority;
