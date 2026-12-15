-- +goose Up
ALTER TABLE tasks
    ADD COLUMN rate_limit_max       integer, -- the stage's rateLimit.max and period when it was queued
    ADD COLUMN rate_limit_period_ms bigint,
    ADD COLUMN pause_initial_ms     bigint,  -- the stage's rateLimit.pause when it was queued
    ADD COLUMN pause_max_ms         bigint;

ALTER TABLE stage_queues
    ADD COLUMN paused_until timestamptz,                -- no task of the queue is claimed before this time
    ADD COLUMN pause_count  integer NOT NULL DEFAULT 0; -- pauses since the last success after a pause

-- One row per claim of a rate-limited task, the exact sliding window of rateLimit.
CREATE TABLE task_claims (
    name       text NOT NULL,        -- stage queue
    claimed_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL  -- claimed_at plus the task's rate limit period
);
CREATE INDEX task_claims_name_idx ON task_claims (name, claimed_at);
CREATE INDEX task_claims_expires_idx ON task_claims (expires_at);

-- +goose Down
DROP TABLE task_claims;
ALTER TABLE stage_queues DROP COLUMN pause_count, DROP COLUMN paused_until;
ALTER TABLE tasks
    DROP COLUMN pause_max_ms,
    DROP COLUMN pause_initial_ms,
    DROP COLUMN rate_limit_period_ms,
    DROP COLUMN rate_limit_max;
