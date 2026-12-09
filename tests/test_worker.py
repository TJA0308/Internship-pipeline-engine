"""Worker tests. They need a working jobqueue.py (they run real jobs through the real queue)."""
from __future__ import annotations

import threading
import time

import httpx
import pytest

from pipeline import handlers, jobqueue
from pipeline.worker import Worker


def make_worker(pg_url, handlers_, **kw):
    kw.setdefault("poll_interval", 0.05)
    kw.setdefault("lease_seconds", 30)
    return Worker(handlers_, worker_id="test-worker", database_url=pg_url, **kw)


def row(conn, job_id):
    cur = conn.execute("SELECT * FROM jobs WHERE id = %s", (job_id,))
    return dict(zip([c.name for c in cur.description], cur.fetchone()))


@pytest.fixture
def worker_factory(pg_url):
    made = []

    def factory(h, **kw):
        w = make_worker(pg_url, h, **kw)
        made.append(w)
        return w

    yield factory
    for w in made:
        w.close()


def test_run_once_runs_handler_and_completes(conn, worker_factory):
    seen = []
    w = worker_factory({"t": lambda job, ctx: seen.append(job.payload)})
    job_id = jobqueue.enqueue(conn, "t", {"x": 1})

    assert w.run_once() is True
    assert seen == [{"x": 1}]
    assert row(conn, job_id)["status"] == "done"
    assert w.run_once() is False  # nothing left


def test_handler_exception_becomes_a_retry_with_the_error_recorded(conn, worker_factory):
    def boom(job, ctx):
        raise ValueError("boom")

    w = worker_factory({"t": boom})
    job_id = jobqueue.enqueue(conn, "t", {})

    w.run_once()
    r = row(conn, job_id)
    assert r["status"] == "queued"
    assert r["last_error"] == "ValueError: boom"


def test_handler_that_keeps_failing_is_dead_lettered(conn, worker_factory):
    def boom(job, ctx):
        raise RuntimeError("still broken")

    w = worker_factory({"t": boom})
    job_id = jobqueue.enqueue(conn, "t", {}, max_attempts=1)

    w.run_once()
    assert row(conn, job_id)["status"] == "dead"


def test_unknown_kind_fails_the_job(conn, worker_factory):
    w = worker_factory({})
    job_id = jobqueue.enqueue(conn, "mystery", {}, max_attempts=1)

    w.run_once()
    r = row(conn, job_id)
    assert r["status"] == "dead"
    assert "no handler" in r["last_error"]


def test_heartbeat_keeps_the_lease_alive_during_a_long_job(conn, worker_factory):
    """Lease is 1s; the handler runs 1.5s. Without a heartbeat, locked_until would be in the past."""
    observed = {}

    def slow(job, ctx):
        time.sleep(1.5)
        observed["lease_still_valid"] = ctx.conn.execute(
            "SELECT locked_until > now() FROM jobs WHERE id = %s", (job.id,)
        ).fetchone()[0]

    w = worker_factory({"t": slow}, lease_seconds=1)
    job_id = jobqueue.enqueue(conn, "t", {})

    w.run_once()
    assert observed["lease_still_valid"] is True
    assert row(conn, job_id)["status"] == "done"


def test_worker_that_lost_its_lease_discards_its_result(conn, worker_factory):
    """Simulate 'someone else took over while I was busy'. The heartbeat must notice, and
    complete() must be refused, leaving the other worker's claim untouched."""
    seen_lost = {}

    def slow(job, ctx):
        ctx.conn.execute("UPDATE jobs SET locked_by = 'other-worker' WHERE id = %s", (job.id,))
        seen_lost["flag"] = ctx.lease_lost.wait(timeout=5)

    w = worker_factory({"t": slow}, lease_seconds=1)
    job_id = jobqueue.enqueue(conn, "t", {})

    assert w.run_once() is True
    assert seen_lost["flag"] is True
    r = row(conn, job_id)
    assert (r["status"], r["locked_by"]) == ("running", "other-worker")
    assert conn.execute("SELECT count(*) FROM job_runs WHERE job_id = %s", (job_id,)).fetchone()[0] == 0


def test_run_loop_processes_jobs_and_stops_on_request(conn, worker_factory):
    done = []
    w = worker_factory({"t": lambda job, ctx: done.append(job.id)})
    ids = [jobqueue.enqueue(conn, "t", {"i": i}) for i in range(5)]

    thread = threading.Thread(target=w.run)
    thread.start()
    deadline = time.monotonic() + 10
    while len(done) < 5 and time.monotonic() < deadline:
        time.sleep(0.05)
    w.stop.set()
    thread.join(timeout=5)

    assert not thread.is_alive()
    assert sorted(done) == sorted(ids)


def test_run_loop_recovers_a_job_abandoned_by_a_dead_worker(conn, worker_factory):
    """End to end: a worker claims a job and 'dies' (we simply never finish it). Its lease
    expires; a live worker's reaper requeues it and the live worker runs it."""
    done = []
    job_id = jobqueue.enqueue(conn, "t", {})
    abandoned = jobqueue.claim(conn, "dead-worker", lease_seconds=60)
    assert abandoned.id == job_id
    conn.execute("UPDATE jobs SET locked_until = now() - interval '1 second' WHERE id = %s", (job_id,))
    conn.execute("UPDATE jobs SET run_at = now() - interval '1 second' WHERE id = %s", (job_id,))

    w = worker_factory({"t": lambda job, ctx: done.append(job.id)}, reap_interval=0.1)
    thread = threading.Thread(target=w.run)
    thread.start()
    deadline = time.monotonic() + 10
    while not done and time.monotonic() < deadline:
        time.sleep(0.05)
    w.stop.set()
    thread.join(timeout=5)

    assert done == [job_id]
    assert row(conn, job_id)["status"] == "done"


# ---------------------------------------------------------------- fetch handler


class FakeClient:
    def __init__(self, payload=None, error=None):
        self.payload, self.error, self.urls = payload, error, []

    def get_json(self, url):
        self.urls.append(url)
        if self.error:
            raise self.error
        return self.payload


GREENHOUSE_BOARD = {
    "jobs": [
        {"id": 1, "title": "SWE Intern", "absolute_url": "https://x/1", "location": {"name": "NYC"}, "content": "&lt;p&gt;hi&lt;/p&gt;"},
        {"id": 2, "title": "Designer", "absolute_url": "https://x/2", "location": {"name": "SF"}},
    ]
}


def test_fetch_handler_stores_postings(conn, worker_factory, monkeypatch):
    client = FakeClient(GREENHOUSE_BOARD)
    monkeypatch.setattr(handlers, "_http", lambda: client)
    w = worker_factory(handlers.HANDLERS)
    job_id = jobqueue.enqueue(conn, "fetch", {"ats": "greenhouse", "slug": "acme", "name": "Acme"})

    w.run_once()

    assert row(conn, job_id)["status"] == "done"
    assert client.urls == ["https://boards-api.greenhouse.io/v1/boards/acme/jobs?content=true"]
    titles = {r[0] for r in conn.execute("SELECT title FROM postings WHERE company = 'acme'")}
    assert titles == {"SWE Intern", "Designer"}


def test_fetch_handler_http_error_retries_and_does_not_touch_postings(conn, worker_factory, monkeypatch):
    # First load a board, then fail the next fetch: nothing may be closed by a failed fetch.
    ok = FakeClient(GREENHOUSE_BOARD)
    monkeypatch.setattr(handlers, "_http", lambda: ok)
    w = worker_factory(handlers.HANDLERS)
    jobqueue.enqueue(conn, "fetch", {"ats": "greenhouse", "slug": "acme"})
    w.run_once()

    request = httpx.Request("GET", "https://boards-api.greenhouse.io/x")
    bad = FakeClient(error=httpx.HTTPStatusError("503", request=request, response=httpx.Response(503, request=request)))
    monkeypatch.setattr(handlers, "_http", lambda: bad)
    job_id = jobqueue.enqueue(conn, "fetch", {"ats": "greenhouse", "slug": "acme"})
    w.run_once()

    r = row(conn, job_id)
    assert r["status"] == "queued" and "HTTPStatusError" in r["last_error"]
    assert conn.execute("SELECT count(*) FROM postings WHERE closed_at IS NOT NULL").fetchone()[0] == 0
    assert conn.execute("SELECT count(*) FROM postings").fetchone()[0] == 2
