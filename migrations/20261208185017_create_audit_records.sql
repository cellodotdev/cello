-- +goose Up
-- One row per audited API call (ADR-0017). Nothing but retention changes a row after it is written.
CREATE TABLE audit_records (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at             timestamptz NOT NULL,
    principal      text        NOT NULL,             -- the caller's Kubernetes username
    method         text        NOT NULL,
    route          text        NOT NULL,             -- the ServeMux pattern's path, e.g. /v1/pipelines/{namespace}/{name}/runs
    status         integer     NOT NULL,
    namespace      text,
    pipeline       text,
    run_id         uuid,
    worker_id      uuid,
    source_address text        NOT NULL
);

CREATE INDEX audit_records_namespace_id_idx ON audit_records (namespace, id);
CREATE INDEX audit_records_at_idx ON audit_records (at);

-- +goose StatementBegin
CREATE FUNCTION audit_records_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_records is append-only';
END;
$$;
-- +goose StatementEnd

-- DELETE stays allowed: retention prunes old records.
CREATE TRIGGER audit_records_append_only BEFORE UPDATE ON audit_records
    FOR EACH ROW EXECUTE FUNCTION audit_records_append_only();

-- +goose Down
DROP TABLE audit_records;
DROP FUNCTION audit_records_append_only();
