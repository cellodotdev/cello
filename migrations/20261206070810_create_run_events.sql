-- +goose Up
-- The history of a run: rows are only inserted, and deleted with their run. seq is a global identity that
-- orders the events of one run; writers and readers serialize per run through advisory locks (see
-- pipelines.Store.AppendEvents) so that "events after seq N" never skips a late commit.
CREATE TABLE run_events (
    seq    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    type   text NOT NULL,
    at     timestamptz NOT NULL,
    detail jsonb NOT NULL DEFAULT '{}'
);
CREATE INDEX run_events_run_seq_idx ON run_events (run_id, seq);

-- +goose Down
DROP TABLE run_events;
