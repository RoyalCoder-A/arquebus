-- arquebus initial schema (SQLite). Requires SQLite 3.35 or newer.

CREATE TABLE arquebus_job_definitions (
    name               TEXT PRIMARY KEY,
    kind               TEXT NOT NULL CHECK (kind IN ('io', 'cpu')),
    max_concurrency    INTEGER NOT NULL,
    max_attempts       INTEGER NOT NULL,
    backoff_kind       TEXT NOT NULL CHECK (backoff_kind IN ('none', 'fixed', 'exponential')),
    backoff_initial_ms INTEGER NULL,
    backoff_factor     INTEGER NULL,
    backoff_max_ms     INTEGER NULL,
    on_worker_failure  TEXT NOT NULL CHECK (on_worker_failure IN ('requeue', 'cancel')),
    updated_at         INTEGER NOT NULL
);

CREATE TABLE arquebus_jobs (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT NOT NULL,
    payload         TEXT NOT NULL,
    status          TEXT NOT NULL
                    CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'canceled')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    lease           INTEGER NOT NULL DEFAULT 0,
    run_at          INTEGER NOT NULL,
    created_at      INTEGER NOT NULL,
    finished_at     INTEGER NULL,
    session_id      TEXT NULL,
    result          TEXT NULL,
    error           TEXT NULL,
    failure_kind    TEXT NULL,
    failure_message TEXT NULL,
    cancel_reason   TEXT NULL
);

CREATE INDEX arquebus_jobs_name_status_run_at ON arquebus_jobs (name, status, run_at);
CREATE INDEX arquebus_jobs_session_id ON arquebus_jobs (session_id);
CREATE INDEX arquebus_jobs_status_finished_at ON arquebus_jobs (status, finished_at);
