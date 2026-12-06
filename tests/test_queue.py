"""Day 2 acceptance tests: these define "done" for pipeline/jobqueue.py.

They run against a real Postgres. Time travel is done by editing locked_until / run_at
directly, so no test sleeps.
"""
from __future__ import annotations

import threading
from datetime import datetime, timedelta, timezone

import pytest
from psycopg.errors import QueryCanceled

from pipeline import db
from pipeline.jobqueue import (
    backoff_seconds,
    claim,
    complete,
    enqueue,
    fail,
    heartbeat,
    reap,
)


def now() -> datetime:
    return datetime.now(timezone.utc)


def row(conn, job_id):
    cur = conn.execute("SELECT * FROM jobs WHERE id = %s", (job_id,))
    cols = [c.name for c in cur.description]
    return dict(zip(cols, cur.fetchone()))


def status(conn, job_id):
    return row(conn, job_id)["status"]


def expire_lease(conn, job_id):
    conn.execute("UPDATE jobs SET locked_until = now() - interval '1 second' WHERE id = %s", (job_id,))


def make_due(conn, job_id):
    conn.execute("UPDATE jobs SET run_at = now() - interval '1 second' WHERE id = %s", (job_id,))


def runs(conn, job_id=None):
    if job_id is None:
        return conn.execute("SELECT count(*), count(*) FILTER (WHERE ok) FROM job_runs").fetchone()
    return conn.execute(
        "SELECT count(*), count(*) FILTER (WHERE ok) FROM job_runs WHERE job_id = %s", (job_id,)
    ).fetchone()


# ---------------------------------------------------------------- enqueue


def test_enqueue_returns_id_and_stores_payload(conn):
    job_id = enqueue(conn, "fetch", {"slug": "stripe", "n": 3})
    r = row(conn, job_id)
    assert (r["kind"], r["status"], r["attempts"]) == ("fetch", "queued", 0)
    assert r["payload"] == {"slug": "stripe", "n": 3}
    assert r["max_attempts"] == 5


def test_enqueue_same_idempotency_key_creates_one_job(conn):
    first = enqueue(conn, "fetch", {}, idempotency_key="fetch:ashby:linear:2026-12-04T12")
    second = enqueue(conn, "fetch", {}, idempotency_key="fetch:ashby:linear:2026-12-04T12")
    assert isinstance(first, int)
    assert second is None
    assert conn.execute("SELECT count(*) FROM jobs").fetchone()[0] == 1


def test_enqueue_without_key_never_dedupes(conn):
    enqueue(conn, "fetch", {})
    enqueue(conn, "fetch", {})
    assert conn.execute("SELECT count(*) FROM jobs").fetchone()[0] == 2


# ---------------------------------------------------------------- claim


def test_claim_on_empty_queue_returns_none(conn):
    assert claim(conn, "w1") is None


def test_claim_marks_running_and_leases(conn):
    job_id = enqueue(conn, "fetch", {"slug": "stripe"})
    job = claim(conn, "w1", lease_seconds=60)

    assert job.id == job_id
    assert (job.kind, job.payload, job.attempts, job.locked_by) == ("fetch", {"slug": "stripe"}, 1, "w1")
    r = row(conn, job_id)
    assert (r["status"], r["locked_by"], r["attempts"]) == ("running", "w1", 1)
    assert r["locked_until"] > now() + timedelta(seconds=30)


def test_claim_ignores_future_jobs(conn):
    enqueue(conn, "fetch", {}, run_at=now() + timedelta(hours=1))
    assert claim(conn, "w1") is None


def test_claim_takes_oldest_run_at_first(conn):
    late = enqueue(conn, "fetch", {}, run_at=now() - timedelta(minutes=1))
    early = enqueue(conn, "fetch", {}, run_at=now() - timedelta(minutes=3))
    middle = enqueue(conn, "fetch", {}, run_at=now() - timedelta(minutes=2))
    order = [claim(conn, "w1").id for _ in range(3)]
    assert order == [early, middle, late]


def test_claim_does_not_hand_out_a_running_job_twice(conn):
    enqueue(conn, "fetch", {})
    assert claim(conn, "w1") is not None
    assert claim(conn, "w2") is None


def test_claim_skips_rows_locked_by_another_transaction(conn, pg_url):
    """The SKIP LOCKED test. Without it, worker B would block behind A's row lock."""
    first = enqueue(conn, "fetch", {}, run_at=now() - timedelta(minutes=2))
    second = enqueue(conn, "fetch", {}, run_at=now() - timedelta(minutes=1))

    other = db.connect(pg_url)
    other.execute("SET statement_timeout = '3s'")  # a blocking claim fails loudly instead of hanging
    try:
        with conn.transaction():
            conn.execute("SELECT id FROM jobs WHERE id = %s FOR UPDATE", (first,))
            try:
                job = claim(other, "w2")
            except QueryCanceled:
                pytest.fail("claim blocked on a locked row: use FOR UPDATE SKIP LOCKED")
        assert job.id == second
    finally:
        other.close()


# ---------------------------------------------------------------- complete / fail


def test_complete_marks_done_and_records_run(conn):
    enqueue(conn, "fetch", {})
    job = claim(conn, "w1")

    assert complete(conn, job) is True
    assert status(conn, job.id) == "done"
    assert runs(conn, job.id) == (1, 1)
    assert claim(conn, "w1") is None


def test_fail_requeues_with_backoff_and_records_error(conn):
    enqueue(conn, "fetch", {})
    job = claim(conn, "w1")

    assert fail(conn, job, "HTTP 503") is True
    r = row(conn, job.id)
    assert r["status"] == "queued"
    assert r["last_error"] == "HTTP 503"
    assert r["attempts"] == 1
    assert r["run_at"] > now()                     # pushed into the future
    assert runs(conn, job.id) == (1, 0)            # one failed attempt recorded
    assert claim(conn, "w1") is None               # not due yet

    make_due(conn, job.id)
    again = claim(conn, "w1")
    assert again.id == job.id and again.attempts == 2


def test_job_dies_after_max_attempts(conn):
    enqueue(conn, "fetch", {}, max_attempts=2)

    job = claim(conn, "w1")
    fail(conn, job, "boom 1")
    make_due(conn, job.id)
    job = claim(conn, "w1")
    fail(conn, job, "boom 2")

    r = row(conn, job.id)
    assert (r["status"], r["attempts"], r["last_error"]) == ("dead", 2, "boom 2")
    make_due(conn, job.id)
    assert claim(conn, "w1") is None
    assert runs(conn, job.id) == (2, 0)


# ---------------------------------------------------------------- reaper


def test_reap_leaves_live_leases_alone(conn):
    enqueue(conn, "fetch", {})
    job = claim(conn, "w1")
    assert reap(conn) == 0
    assert status(conn, job.id) == "running"


def test_reap_requeues_job_from_dead_worker(conn):
    enqueue(conn, "fetch", {})
    job = claim(conn, "w1")
    expire_lease(conn, job.id)

    assert reap(conn) == 1
    assert status(conn, job.id) == "queued"
    make_due(conn, job.id)
    assert claim(conn, "w2").id == job.id


def test_reap_dead_letters_job_that_is_out_of_attempts(conn):
    """A poison job that keeps killing its worker must not loop forever."""
    enqueue(conn, "fetch", {}, max_attempts=1)
    job = claim(conn, "w1")
    expire_lease(conn, job.id)

    assert reap(conn) == 1
    assert status(conn, job.id) == "dead"


def test_reap_ignores_done_and_queued_jobs(conn):
    enqueue(conn, "fetch", {})
    done = claim(conn, "w1")
    complete(conn, done)
    enqueue(conn, "fetch", {})
    conn.execute("UPDATE jobs SET locked_until = now() - interval '1 hour'")
    assert reap(conn) == 0


# ---------------------------------------------------------------- fencing + heartbeat


def test_stale_worker_cannot_finish_a_job_it_lost(conn):
    """Worker A stalls, its lease expires, the reaper requeues, B takes over.
    When A wakes up and tries to finish, it must be refused and must change nothing."""
    enqueue(conn, "fetch", {})
    a = claim(conn, "A")
    expire_lease(conn, a.id)
    assert reap(conn) == 1
    make_due(conn, a.id)
    b = claim(conn, "B")
    assert b.id == a.id

    assert complete(conn, a) is False
    assert fail(conn, a, "late failure") is False
    assert heartbeat(conn, a) is False

    r = row(conn, a.id)
    assert (r["status"], r["locked_by"], r["last_error"]) == ("running", "B", None)
    assert runs(conn, a.id) == (0, 0)

    assert complete(conn, b) is True
    assert status(conn, a.id) == "done"
    assert runs(conn, a.id) == (1, 1)


def test_cannot_complete_the_same_job_twice(conn):
    enqueue(conn, "fetch", {})
    job = claim(conn, "w1")
    assert complete(conn, job) is True
    assert complete(conn, job) is False
    assert runs(conn, job.id) == (1, 1)


def test_heartbeat_extends_the_lease(conn):
    enqueue(conn, "fetch", {})
    job = claim(conn, "w1", lease_seconds=10)
    before = row(conn, job.id)["locked_until"]

    assert heartbeat(conn, job, lease_seconds=3600) is True
    assert row(conn, job.id)["locked_until"] > before + timedelta(minutes=30)


# ---------------------------------------------------------------- backoff


@pytest.mark.parametrize("attempts", [1, 2, 3, 4, 10, 30])
def test_backoff_is_exponential_jittered_and_capped(attempts):
    nominal = min(30 * 2 ** (attempts - 1), 3600)
    samples = [backoff_seconds(attempts) for _ in range(200)]
    assert all(0.5 * nominal <= s <= 1.5 * nominal for s in samples)
    assert len(set(samples)) > 1, "no jitter"


# ---------------------------------------------------------------- throughput + concurrency


def test_single_worker_drains_100_jobs(conn):
    for i in range(100):
        enqueue(conn, "noop", {"i": i})

    handled = 0
    while (job := claim(conn, "w1")) is not None:
        assert complete(conn, job) is True
        handled += 1

    assert handled == 100
    assert conn.execute("SELECT count(*) FROM jobs WHERE status = 'done'").fetchone()[0] == 100
    assert runs(conn) == (100, 100)


def test_four_concurrent_workers_run_each_job_exactly_once(conn, pg_url):
    total = 200
    for i in range(total):
        enqueue(conn, "noop", {"i": i})

    handled: list[int] = []
    lock = threading.Lock()
    errors: list[BaseException] = []

    def worker(name: str) -> None:
        c = db.connect(pg_url)
        try:
            while (job := claim(c, name)) is not None:
                complete(c, job)
                with lock:
                    handled.append(job.id)
        except BaseException as exc:  # surfaced below, not swallowed
            errors.append(exc)
        finally:
            c.close()

    threads = [threading.Thread(target=worker, args=(f"w{n}",)) for n in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert not errors, errors
    assert len(handled) == total
    assert len(set(handled)) == total, "a job was claimed by two workers"
    assert runs(conn) == (total, total)
    assert conn.execute("SELECT count(*) FROM jobs WHERE status <> 'done'").fetchone()[0] == 0
