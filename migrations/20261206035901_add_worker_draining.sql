-- +goose Up
ALTER TABLE workers ADD COLUMN draining boolean NOT NULL DEFAULT false; -- true: the worker finishes its tasks and claims no more

-- +goose Down
ALTER TABLE workers DROP COLUMN draining;
