-- +goose Up
CREATE TABLE workers (
    id           uuid PRIMARY KEY DEFAULT uuidv7(),
    name         text NOT NULL,
    task_names   jsonb NOT NULL,          -- JSON array of the task names this worker handles
    capacity     integer NOT NULL CHECK (capacity >= 1),
    lifecycle    text NOT NULL CHECK (lifecycle IN ('long-running', 'single-task')),
    last_seen_at timestamptz NOT NULL DEFAULT now(),
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE tasks (
    id            uuid PRIMARY KEY DEFAULT uuidv7(),
    name          text NOT NULL,
    state         text NOT NULL DEFAULT 'queued' CHECK (state IN ('queued', 'assigned', 'succeeded', 'failed')),
    input         jsonb NOT NULL,
    output        jsonb,
    error_message text,
    attempt       integer NOT NULL DEFAULT 0,
    worker_id     uuid,                   -- no foreign key: worker rows are deleted when a worker leaves
    assigned_at   timestamptz,
    finished_at   timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX tasks_queued_idx ON tasks (name, created_at, id) WHERE state = 'queued';
CREATE INDEX tasks_assigned_worker_idx ON tasks (worker_id) WHERE state = 'assigned';
-- +goose Down
DROP TABLE tasks;
DROP TABLE workers;
