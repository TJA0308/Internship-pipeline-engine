from __future__ import annotations

import threading
from datetime import datetime, timezone

from pipeline import db, handlers, jobqueue
from pipeline.config import Company
from pipeline.scheduler import tick
from pipeline.worker import Worker

COMPANIES = [Company(f"C{i}", "greenhouse", f"c{i}") for i in range(10)] + [Company("L", "lever", "l")]
MORNING = datetime(2026, 12, 9, 6, 0, tzinfo=timezone.utc)    # before the digest hour
AFTERNOON = datetime(2026, 12, 9, 14, 0, tzinfo=timezone.utc)  # after it


def count(conn, kind):
    return conn.execute("SELECT count(*) FROM jobs WHERE kind = %s", (kind,)).fetchone()[0]


def test_first_tick_enqueues_every_fetch_and_no_digest_before_the_hour(conn):
    result = tick(conn, COMPANIES, now=MORNING)
    assert (result.fetch_enqueued, result.digest_enqueued) == (11, False)
    assert count(conn, "fetch") == 11 and count(conn, "digest") == 0


def test_digest_is_enqueued_once_after_the_hour(conn):
    assert tick(conn, COMPANIES, now=AFTERNOON).digest_enqueued is True
    assert tick(conn, COMPANIES, now=AFTERNOON.replace(hour=15)).digest_enqueued is False
    assert count(conn, "digest") == 1


def test_repeated_ticks_in_one_bucket_add_nothing(conn):
    tick(conn, COMPANIES, now=AFTERNOON)
    again = tick(conn, COMPANIES, now=AFTERNOON.replace(minute=30))
    assert (again.fetch_enqueued, again.fetch_skipped, again.digest_enqueued) == (0, 11, False)
    assert count(conn, "fetch") == 11


def test_new_bucket_and_new_day_enqueue_again(conn):
    tick(conn, COMPANIES, now=AFTERNOON)                             # bucket 12, digest for the 9th
    later = tick(conn, COMPANIES, now=AFTERNOON.replace(hour=19))    # bucket 18
    assert later.fetch_enqueued == 11 and later.digest_enqueued is False
    next_day = tick(conn, COMPANIES, now=AFTERNOON.replace(day=10))
    assert next_day.digest_enqueued is True
    assert count(conn, "digest") == 2


def test_two_schedulers_ticking_at_once_still_make_one_of_everything(conn, pg_url):
    """The reason idempotency keys exist: no leader election, no locks, same result."""
    results, errors = [], []
    barrier = threading.Barrier(2)

    def scheduler():
        c = db.connect(pg_url)
        try:
            barrier.wait()
            for _ in range(5):
                results.append(tick(c, COMPANIES, now=AFTERNOON))
        except BaseException as exc:
            errors.append(exc)
        finally:
            c.close()

    threads = [threading.Thread(target=scheduler) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert not errors, errors
    assert count(conn, "fetch") == 11
    assert count(conn, "digest") == 1
    assert sum(r.fetch_enqueued for r in results) == 11
    assert sum(r.digest_enqueued for r in results) == 1


def test_digest_job_runs_through_a_worker_and_posts_once(conn, pg_url, monkeypatch):
    sent = []
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://discord.example/webhook/secret")
    monkeypatch.setattr(handlers, "send_discord", lambda url, msg: sent.append(msg))
    w = Worker(handlers.HANDLERS, worker_id="t", database_url=pg_url, poll_interval=0.05)
    try:
        jobqueue.enqueue(conn, "digest", {"date": "2026-12-09"}, idempotency_key="digest:2026-12-09")
        jobqueue.enqueue(conn, "digest", {"date": "2026-12-09"})  # a duplicate job slipping past the key
        while w.run_once():
            pass
    finally:
        w.close()

    assert len(sent) == 1
    assert conn.execute("SELECT count(*) FROM jobs WHERE status = 'done'").fetchone()[0] == 2


def test_digest_job_without_a_webhook_is_skipped_not_failed(conn, pg_url, monkeypatch):
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)
    w = Worker(handlers.HANDLERS, worker_id="t", database_url=pg_url, poll_interval=0.05)
    try:
        jobqueue.enqueue(conn, "digest", {"date": "2026-12-09"})
        w.run_once()
    finally:
        w.close()
    assert conn.execute("SELECT status FROM jobs").fetchone()[0] == "done"
    assert conn.execute("SELECT count(*) FROM digests_sent").fetchone()[0] == 0
