-- +goose Up
-- runs.traceparent is the run span's own W3C trace context; trace_parent_span_id is the caller's span id when
-- the trigger carried a valid traceparent. tasks.traceparent is the stage span's context, the parent of the
-- task's deliveries. Rows from before this migration have NULLs: no spans, no traceparent for workers.
ALTER TABLE runs
    ADD COLUMN traceparent text,
    ADD COLUMN tracestate text,
    ADD COLUMN trace_parent_span_id text;
ALTER TABLE tasks
    ADD COLUMN traceparent text,
    ADD COLUMN tracestate text;

-- +goose Down
ALTER TABLE tasks DROP COLUMN tracestate, DROP COLUMN traceparent;
ALTER TABLE runs DROP COLUMN trace_parent_span_id, DROP COLUMN tracestate, DROP COLUMN traceparent;
