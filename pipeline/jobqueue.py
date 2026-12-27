"""A job queue on Postgres. At-least-once delivery, so every handler must be idempotent.

A job moves  queued -> running -> done
                 ^        |
                 +--------+   failed or lease expired, with attempts left
                          +-> dead   (out of attempts)

Each function is a single SQL statement, so it is atomic on an autocommit connection:
a process can die between any two calls without leaving a job half-updated.

Ownership ("fencing"): complete, fail and heartbeat only touch a row that is still
`running`, locked by this worker, on the same attempt number. A worker that stalled past
its lease and was replaced therefore changes nothing.
"""
from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

BACKOFF_BASE_SECONDS = 30
BACKOFF_CAP_SECONDS = 3600


@dataclass(frozen=True)
class Job:
    id: int
    kind: str
    payload: dict[str, Any]
    attempts: int
    max_attempts: int
    locked_by: str


def enqueue(
    conn: psycopg.Connection,
    kind: str,
    payload: dict[str, Any],
    *,
    run_at: datetime | None = None,
    idempotency_key: str | None = None,
    max_attempts: int = 5,
) -> int | None:
    """Add a job. Returns its id, or None if idempotency_key already exists."""
    row = conn.execute(
        """
        INSERT INTO jobs (kind, payload, run_at, idempotency_key, max_attempts)
        VALUES (%s, %s, COALESCE(%s::timestamptz, now()), %s, %s)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING id
        """,
        (kind, Jsonb(payload), run_at, idempotency_key, max_attempts),
    ).fetchone()
    return row[0] if row else None


def claim(conn: psycopg.Connection, worker_id: str, lease_seconds: float = 120) -> Job | None:
    """Take the oldest due job, or None. Never waits on another worker.

    FOR UPDATE locks the chosen row until this statement commits; SKIP LOCKED makes other
    claimers pass over it and take the next one instead of queueing behind it.
    """
    row = conn.execute(
        """
        UPDATE jobs
           SET status = 'running',
               attempts = attempts + 1,
               locked_by = %s,
               locked_at = now(),
               locked_until = now() + make_interval(secs => %s)
         WHERE id = (
                   SELECT id FROM jobs
                    WHERE status = 'queued' AND run_at <= now()
                    ORDER BY run_at, id
                    LIMIT 1
                      FOR UPDATE SKIP LOCKED
               )
        RETURNING id, kind, payload, attempts, max_attempts, locked_by
        """,
        (worker_id, lease_seconds),
    ).fetchone()
    return Job(*row) if row else None


def complete(conn: psycopg.Connection, job: Job) -> bool:
    """Mark done and log the attempt. False (and no change) if the job is no longer ours."""
    return (
        conn.execute(
            """
            WITH finished AS (
                UPDATE jobs
                   SET status = 'done', locked_by = NULL, locked_until = NULL
                 WHERE id = %s AND status = 'running' AND locked_by = %s AND attempts = %s
                RETURNING id, locked_at
            )
            INSERT INTO job_runs (job_id, started_at, ok)
            SELECT id, locked_at, true FROM finished
            """,
            (job.id, job.locked_by, job.attempts),
        ).rowcount
        == 1
    )


def fail(conn: psycopg.Connection, job: Job, error: str) -> bool:
    """Log a failed attempt, then retry later or dead-letter. Same ownership rule as complete."""
    return (
        conn.execute(
            """
            WITH finished AS (
                UPDATE jobs
                   SET status = CASE WHEN attempts < max_attempts THEN 'queued' ELSE 'dead' END,
                       run_at = CASE WHEN attempts < max_attempts
                                     THEN now() + make_interval(secs => %s) ELSE run_at END,
                       last_error = %s,
                       locked_by = NULL,
                       locked_until = NULL
                 WHERE id = %s AND status = 'running' AND locked_by = %s AND attempts = %s
                RETURNING id, locked_at
            )
            INSERT INTO job_runs (job_id, started_at, ok, error)
            SELECT id, locked_at, false, %s FROM finished
            """,
            (backoff_seconds(job.attempts), error, job.id, job.locked_by, job.attempts, error),
        ).rowcount
        == 1
    )


def heartbeat(conn: psycopg.Connection, job: Job, lease_seconds: float = 120) -> bool:
    """Extend the lease on a job we still own."""
    return (
        conn.execute(
            """
            UPDATE jobs
               SET locked_until = now() + make_interval(secs => %s)
             WHERE id = %s AND status = 'running' AND locked_by = %s AND attempts = %s
            """,
            (lease_seconds, job.id, job.locked_by, job.attempts),
        ).rowcount
        == 1
    )


def reap(conn: psycopg.Connection) -> int:
    """Take back jobs whose lease expired (worker dead or stalled). Returns how many.

    The lost attempt was already counted at claim time, so a job that keeps killing its
    worker runs out of attempts and ends up dead instead of looping.
    """
    return conn.execute(
        """
        UPDATE jobs
           SET status = CASE WHEN attempts < max_attempts THEN 'queued' ELSE 'dead' END,
               locked_by = NULL,
               locked_until = NULL
         WHERE id IN (
                   SELECT id FROM jobs
                    WHERE status = 'running' AND locked_until < now()
                      FOR UPDATE SKIP LOCKED
               )
        """
    ).rowcount


def backoff_seconds(attempts: int) -> float:
    """30s, 1m, 2m, 4m ... capped at an hour, then jittered by +/-50%.

    The jitter spreads out jobs that failed together (a board API outage), so they do
    not all retry in the same instant.
    """
    nominal = min(BACKOFF_BASE_SECONDS * 2 ** (attempts - 1), BACKOFF_CAP_SECONDS)
    return nominal * random.uniform(0.5, 1.5)
