-- +goose Up
CREATE TABLE pipelines (
    id          uuid PRIMARY KEY DEFAULT uuidv7(),
    uid         uuid NOT NULL,          -- Kubernetes metadata.uid of the Pipeline resource
    namespace   text NOT NULL,
    name        text NOT NULL,
    generation  bigint NOT NULL,
    spec        jsonb NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now(),
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (namespace, name)
);
-- +goose Down
DROP TABLE pipelines;
