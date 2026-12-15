-- +goose Up
ALTER TABLE runs ADD COLUMN failed_tasks integer NOT NULL DEFAULT 0; -- tasks that ended failed in the stages the run has judged

-- +goose Down
ALTER TABLE runs DROP COLUMN failed_tasks;
