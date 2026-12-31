"""The scheduler: decides *when* work should exist, and enqueues it. It does no work itself.

    python -m pipeline.scheduler              # run forever, one tick a minute
    python -m pipeline.scheduler --once       # a single tick, then exit

A tick enqueues, idempotently:
  * one fetch job per company per hour                 key: fetch:{ats}:{slug}:{hour}
  * one alert job per 10 minutes                       key: alert:{time, to 10 minutes}
  * today's digest, only with --digest-hour-utc        key: digest:{YYYY-MM-DD}

Because every job has a deterministic idempotency key, the scheduler can be restarted, run
twice by mistake, or run on two machines, and the queue still ends up with exactly one job
per (thing, time window). That is the whole reason it needs no leader election or locking.
"""
from __future__ import annotations

import argparse
import logging
import signal
import threading
from dataclasses import dataclass
from datetime import datetime, timezone

import psycopg

from . import db, jobqueue
from .config import Company, load_companies
from .enqueue_fetches import enqueue_fetches

log = logging.getLogger("scheduler")

DIGEST_HOUR_UTC = 13  # 8am US Eastern (winter); change with --digest-hour-utc


@dataclass(frozen=True)
class TickResult:
    fetch_enqueued: int
    fetch_skipped: int
    digest_enqueued: bool


def tick(
    conn: psycopg.Connection,
    companies: list[Company],
    now: datetime | None = None,
    digest_hour_utc: int | None = DIGEST_HOUR_UTC,
) -> TickResult:
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    enqueued, skipped = enqueue_fetches(conn, companies, now)

    slot = f"{now:%Y-%m-%dT%H}:{now.minute // 10}0"
    jobqueue.enqueue(conn, "alert", {}, idempotency_key=f"alert:{slot}")

    digest_enqueued = False
    if digest_hour_utc is not None and now.hour >= digest_hour_utc:
        today = now.date().isoformat()
        job_id = jobqueue.enqueue(
            conn, "digest", {"date": today}, idempotency_key=f"digest:{today}", max_attempts=5
        )
        digest_enqueued = job_id is not None
    return TickResult(enqueued, skipped, digest_enqueued)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--once", action="store_true", help="run one tick and exit")
    parser.add_argument("--interval", type=float, default=60.0, help="seconds between ticks")
    parser.add_argument("--digest-hour-utc", type=int, help=f"also send a daily digest after this hour (e.g. {DIGEST_HOUR_UTC})")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")
    stop = threading.Event()
    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), lambda *_: stop.set())

    companies = load_companies()
    with db.connect() as conn:
        db.migrate(conn)
        while not stop.is_set():
            result = tick(conn, companies, digest_hour_utc=args.digest_hour_utc)
            if result.fetch_enqueued or result.digest_enqueued:
                log.info(
                    "tick: %d fetch job(s) enqueued, digest %s",
                    result.fetch_enqueued, "enqueued" if result.digest_enqueued else "not due/already queued",
                )
            if args.once:
                break
            stop.wait(args.interval)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
