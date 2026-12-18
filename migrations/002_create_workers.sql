CREATE TABLE workers (
    id             TEXT        PRIMARY KEY,
    hostname       TEXT        NOT NULL,
    queue          TEXT        NOT NULL,
    concurrency    INT         NOT NULL,
    status         TEXT        NOT NULL,
    active_jobs    INT         NOT NULL DEFAULT 0,
    last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT now(),
    registered_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    stopped_at     TIMESTAMPTZ
);

-- Remember which worker is running each job.
ALTER TABLE jobs ADD COLUMN worker_id TEXT;