"""Enqueue one fetch job per company in companies.yaml.

    python -m pipeline.enqueue_fetches

Safe to run as often as you like. The idempotency key includes a 6-hour bucket, so running
this twice in the same window enqueues nothing the second time; the scheduler (Day 4) just
calls enqueue_fetches() in a loop and relies on that.

Politeness across workers: PoliteClient only spaces requests inside one process. With
several workers, jobs for the same host could run at the same moment. So each job gets
run_at = now + (its index among companies on that ATS) seconds. Jobs for one host become
due about one second apart, which keeps total traffic near one request per second per host
no matter how many workers are running.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone

import psycopg

from . import db, jobqueue
from .config import Company, load_companies

BUCKET_HOURS = 6
STAGGER_SECONDS = 1.0


def bucket(now: datetime) -> str:
    """'2026-12-08T06' for any time between 06:00 and 11:59 UTC on that day."""
    now = now.astimezone(timezone.utc)
    return f"{now:%Y-%m-%d}T{(now.hour // BUCKET_HOURS) * BUCKET_HOURS:02d}"


def idempotency_key(company: Company, now: datetime) -> str:
    return f"fetch:{company.ats}:{company.slug}:{bucket(now)}"


def enqueue_fetches(
    conn: psycopg.Connection,
    companies: list[Company],
    now: datetime | None = None,
) -> tuple[int, int]:
    """Returns (newly enqueued, already queued for this bucket)."""
    now = now or datetime.now(timezone.utc)
    per_host: Counter[str] = Counter()
    enqueued = skipped = 0
    for company in companies:
        offset = per_host[company.ats] * STAGGER_SECONDS
        per_host[company.ats] += 1
        job_id = jobqueue.enqueue(
            conn,
            "fetch",
            {"ats": company.ats, "slug": company.slug, "name": company.name},
            run_at=now + timedelta(seconds=offset),
            idempotency_key=idempotency_key(company, now),
            max_attempts=5,
        )
        if job_id is None:
            skipped += 1
        else:
            enqueued += 1
    return enqueued, skipped


def main() -> int:
    companies = load_companies()
    with db.connect() as conn:
        db.migrate(conn)
        enqueued, skipped = enqueue_fetches(conn, companies)
    print(f"enqueued {enqueued} fetch jobs, {skipped} already queued for this {BUCKET_HOURS}h bucket")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
