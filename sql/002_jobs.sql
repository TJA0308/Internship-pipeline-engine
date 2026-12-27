-- The job queue. One row per unit of work; all queue state lives here.
CREATE TABLE IF NOT EXISTS jobs (
    id              bigserial   PRIMARY KEY,
    kind            text        NOT NULL,
    payload         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    status          text        NOT NULL DEFAULT 'queued'
                    CHECK (status IN ('queued', 'running', 'done', 'dead')),
    run_at          timestamptz NOT NULL DEFAULT now(),   -- not claimable before this
    attempts        int         NOT NULL DEFAULT 0,       -- counted at claim time
    max_attempts    int         NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    locked_by       text,
    locked_at       timestamptz,                          -- when the current attempt started
    locked_until    timestamptz,                          -- the lease; past this, the reaper takes it back
    last_error      text,
    idempotency_key text        UNIQUE,                   -- NULLs never collide
    created_at      timestamptz NOT NULL DEFAULT now()
);

-- Partial indexes: finished jobs pile up, and neither query below ever wants them.
CREATE INDEX IF NOT EXISTS jobs_due_idx ON jobs (run_at) WHERE status = 'queued';
CREATE INDEX IF NOT EXISTS jobs_lease_idx ON jobs (locked_until) WHERE status = 'running';

-- One row per attempt that reported a result. Attempts whose worker died leave no row.
CREATE TABLE IF NOT EXISTS job_runs (
    id          bigserial   PRIMARY KEY,
    job_id      bigint      NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    started_at  timestamptz NOT NULL,
    finished_at timestamptz NOT NULL DEFAULT now(),
    ok          boolean     NOT NULL,
    error       text
);

CREATE INDEX IF NOT EXISTS job_runs_job_idx ON job_runs (job_id);
