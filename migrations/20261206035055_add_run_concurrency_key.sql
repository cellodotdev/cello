-- +goose Up
ALTER TABLE runs ADD COLUMN concurrency_key text; -- Concurrency-Key of the request that started the run

-- At most one running run per pipeline and key; finished runs release the key.
CREATE UNIQUE INDEX runs_concurrency_key_idx ON runs (pipeline_id, concurrency_key) WHERE state = 'running';

-- +goose Down
DROP INDEX runs_concurrency_key_idx;
ALTER TABLE runs DROP COLUMN concurrency_key;
