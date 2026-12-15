-- +goose Up
ALTER TABLE tasks
    ADD COLUMN not_before         timestamptz,                                  -- a queued task is claimable from this time on
    ADD COLUMN max_attempts       integer NOT NULL DEFAULT 1 CHECK (max_attempts >= 1), -- the stage's retry.maxAttempts when it was queued
    ADD COLUMN backoff_type       text CHECK (backoff_type IN ('Fixed', 'Exponential')),
    ADD COLUMN backoff_initial_ms bigint,
    ADD COLUMN backoff_max_ms     bigint;

-- +goose Down
ALTER TABLE tasks
    DROP COLUMN backoff_max_ms,
    DROP COLUMN backoff_initial_ms,
    DROP COLUMN backoff_type,
    DROP COLUMN max_attempts,
    DROP COLUMN not_before;
