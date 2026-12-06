"""The job queue. YOU write this file; the tests in tests/test_queue.py define done.

Design: at-least-once delivery + idempotent jobs, all state in Postgres.
Answer the five questions at the bottom of DECISIONS.md before writing any SQL.

Contract (each function takes a psycopg connection opened with autocommit=True):

    enqueue(conn, kind, payload, *, run_at=None, idempotency_key=None, max_attempts=5)
        -> job id, or None if idempotency_key already exists (not an error).

    claim(conn, worker_id, lease_seconds=120)
        -> Job | None. Atomically picks ONE due queued job (oldest run_at first), marks it
        running, sets locked_by / locked_until, increments attempts. Must never block on a
        row another worker is claiming, and never hand the same job to two workers.

    complete(conn, job)
        -> bool. Marks the job done and records the attempt in job_runs. Returns False and
        changes NOTHING if this worker no longer owns the job (lease expired and reaped,
        maybe re-claimed by someone else). That check is the "fencing" guard.

    fail(conn, job, error)
        -> bool. Same ownership rule as complete. Records the attempt in job_runs (ok = false)
        and last_error. If attempts < max_attempts: back to 'queued' with run_at pushed out by
        backoff_seconds(attempts). Otherwise 'dead' (the dead-letter queue).

    heartbeat(conn, job, lease_seconds=120)
        -> bool. Extends locked_until if (and only if) this worker still owns the job.

    reap(conn)
        -> int, the number of jobs touched. Finds 'running' jobs whose locked_until has passed
        (their worker died or stalled). Back to 'queued' if attempts < max_attempts, else
        'dead' so a poison job that keeps killing workers can't loop forever.

    backoff_seconds(attempts)
        -> float. Pure function. Nominal delay is 30 * 2**(attempts - 1) seconds (30s, 1m,
        2m, 4m ...), randomised by +/-50% jitter, and capped at one hour before jitter.
        Why jitter? Write your answer in DECISIONS.md.

Columns the tests rely on (create them in sql/002_jobs.sql):

    jobs(id, kind, payload jsonb, status, run_at, attempts, max_attempts, locked_by,
         locked_until, last_error, idempotency_key UNIQUE, created_at)
        status in ('queued', 'running', 'done', 'dead')
        partial index on (run_at) WHERE status = 'queued'

    job_runs(id, job_id -> jobs, started_at, finished_at, ok boolean, error text)
        one row per finished attempt
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

import psycopg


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
    raise NotImplementedError


def claim(conn: psycopg.Connection, worker_id: str, lease_seconds: int = 120) -> Job | None:
    raise NotImplementedError


def complete(conn: psycopg.Connection, job: Job) -> bool:
    raise NotImplementedError


def fail(conn: psycopg.Connection, job: Job, error: str) -> bool:
    raise NotImplementedError


def heartbeat(conn: psycopg.Connection, job: Job, lease_seconds: int = 120) -> bool:
    raise NotImplementedError


def reap(conn: psycopg.Connection) -> int:
    raise NotImplementedError


def backoff_seconds(attempts: int) -> float:
    raise NotImplementedError
