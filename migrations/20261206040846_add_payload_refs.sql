-- +goose Up
-- A payload passed by reference stores JSON null in the jsonb column and the object key in the ref column.
ALTER TABLE runs ADD COLUMN input_ref text;
ALTER TABLE tasks
    ADD COLUMN input_ref  text,
    ADD COLUMN output_ref text;

-- +goose Down
ALTER TABLE tasks DROP COLUMN output_ref, DROP COLUMN input_ref;
ALTER TABLE runs DROP COLUMN input_ref;
