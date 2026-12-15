-- +goose Up
ALTER TABLE tasks DROP CONSTRAINT tasks_state_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_state_check CHECK (state IN ('queued', 'assigned', 'succeeded', 'failed', 'cancelled'));
ALTER TABLE runs DROP CONSTRAINT runs_state_check;
ALTER TABLE runs ADD CONSTRAINT runs_state_check CHECK (state IN ('running', 'succeeded', 'failed', 'cancelled'));

-- +goose Down
UPDATE tasks SET state = 'failed' WHERE state = 'cancelled';
UPDATE runs SET state = 'failed' WHERE state = 'cancelled';
ALTER TABLE tasks DROP CONSTRAINT tasks_state_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_state_check CHECK (state IN ('queued', 'assigned', 'succeeded', 'failed'));
ALTER TABLE runs DROP CONSTRAINT runs_state_check;
ALTER TABLE runs ADD CONSTRAINT runs_state_check CHECK (state IN ('running', 'succeeded', 'failed'));
