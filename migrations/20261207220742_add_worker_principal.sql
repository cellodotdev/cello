-- +goose Up
ALTER TABLE workers ADD COLUMN principal text; -- credential subject that registered the session (ADR-0014); NULL for sessions from before authentication

-- +goose Down
ALTER TABLE workers DROP COLUMN principal;
