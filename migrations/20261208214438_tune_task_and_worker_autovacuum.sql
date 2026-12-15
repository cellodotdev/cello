-- +goose Up
-- tasks takes inserts and in-place updates at the rate of the whole system and keeps millions of finished rows until
-- retention deletes them: the default 20% scale factor lets a 1M-row table collect 200k dead rows before it is vacuumed,
-- and an insert-only stretch is not visited until the freeze age. Vacuum after 1% (and after 5000 rows on a small table).
ALTER TABLE tasks SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 5000,
    autovacuum_vacuum_insert_scale_factor = 0.01,
    autovacuum_vacuum_insert_threshold = 5000,
    autovacuum_analyze_scale_factor = 0.005,
    autovacuum_analyze_threshold = 5000
);
-- workers is small and every row is updated on every heartbeat, so its dead rows pile up in a handful of pages: a fixed
-- threshold keeps it vacuumed whatever its size.
ALTER TABLE workers SET (
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold = 500,
    autovacuum_analyze_scale_factor = 0,
    autovacuum_analyze_threshold = 500
);

-- +goose Down
ALTER TABLE workers RESET (
    autovacuum_vacuum_scale_factor,
    autovacuum_vacuum_threshold,
    autovacuum_analyze_scale_factor,
    autovacuum_analyze_threshold
);
ALTER TABLE tasks RESET (
    autovacuum_vacuum_scale_factor,
    autovacuum_vacuum_threshold,
    autovacuum_vacuum_insert_scale_factor,
    autovacuum_vacuum_insert_threshold,
    autovacuum_analyze_scale_factor,
    autovacuum_analyze_threshold
);
