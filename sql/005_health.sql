-- Read-only views for "is the queue all right?". Nothing in the pipeline depends on them.

-- One row. Worry if oldest_due_wait keeps growing (no worker is claiming), expired_leases
-- stays above 0 (no reaper is running) or dead is above 0 (a job used up its attempts).
CREATE VIEW queue_health AS
SELECT
    count(*) FILTER (WHERE status = 'queued')                             AS queued,
    count(*) FILTER (WHERE status = 'queued' AND run_at <= now())         AS due_now,
    count(*) FILTER (WHERE status = 'running')                            AS running,
    count(*) FILTER (WHERE status = 'running' AND locked_until < now())   AS expired_leases,
    count(*) FILTER (WHERE status = 'dead')                               AS dead,
    -- Measured from run_at, so a job waiting out its retry delay does not count.
    now() - min(run_at) FILTER (WHERE status = 'queued' AND run_at <= now()) AS oldest_due_wait,
    (SELECT max(finished_at) FROM job_runs WHERE ok)                      AS last_success,
    (SELECT count(*) FROM job_runs
      WHERE NOT ok AND finished_at > now() - interval '1 hour')           AS failures_last_hour
FROM jobs;

CREATE VIEW job_counts AS
SELECT kind, status, count(*) AS jobs
FROM jobs
GROUP BY kind, status
ORDER BY kind, status;

CREATE VIEW dead_jobs AS
SELECT id, kind, payload, attempts, last_error, created_at
FROM jobs
WHERE status = 'dead'
ORDER BY created_at DESC;
