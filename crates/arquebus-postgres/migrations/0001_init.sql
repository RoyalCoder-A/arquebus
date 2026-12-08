-- arquebus initial schema (PostgreSQL).

CREATE TABLE arquebus_job_definitions (
    name               TEXT PRIMARY KEY,
    kind               TEXT NOT NULL CHECK (kind IN ('io', 'cpu')),
    max_concurrency    INTEGER NOT NULL,
    max_attempts       INTEGER NOT NULL,
    backoff_kind       TEXT NOT NULL CHECK (backoff_kind IN ('none', 'fixed', 'exponential')),
    backoff_initial_ms BIGINT NULL,
    backoff_factor     BIGINT NULL,
    backoff_max_ms     BIGINT NULL,
    on_worker_failure  TEXT NOT NULL CHECK (on_worker_failure IN ('requeue', 'cancel')),
    updated_at         BIGINT NOT NULL
);

CREATE TABLE arquebus_jobs (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name            TEXT NOT NULL,
    payload         TEXT NOT NULL,
    status          TEXT NOT NULL
                    CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'canceled')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    lease           BIGINT NOT NULL DEFAULT 0,
    run_at          BIGINT NOT NULL,
    session_id      TEXT NULL,
    result          TEXT NULL,
    error           TEXT NULL,
    failure_kind    TEXT NULL,
    failure_message TEXT NULL,
    cancel_reason   TEXT NULL,
    created_at      BIGINT NOT NULL,
    finished_at     BIGINT NULL
);

CREATE INDEX arquebus_jobs_name_status_run_at_idx ON arquebus_jobs (name, status, run_at);
CREATE INDEX arquebus_jobs_session_id_idx ON arquebus_jobs (session_id);
CREATE INDEX arquebus_jobs_status_finished_at_idx ON arquebus_jobs (status, finished_at);
