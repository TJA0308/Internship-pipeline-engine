from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pipeline.config import Company
from pipeline.enqueue_fetches import bucket, enqueue_fetches, idempotency_key

NOW = datetime(2026, 12, 8, 7, 30, tzinfo=timezone.utc)

COMPANIES = [
    Company("A", "greenhouse", "a"),
    Company("B", "greenhouse", "b"),
    Company("C", "greenhouse", "c"),
    Company("D", "lever", "d"),
    Company("E", "ashby", "e"),
]


def test_bucket_is_six_hours_in_utc():
    assert bucket(datetime(2026, 12, 8, 0, 0, tzinfo=timezone.utc)) == "2026-12-08T00"
    assert bucket(datetime(2026, 12, 8, 5, 59, tzinfo=timezone.utc)) == "2026-12-08T00"
    assert bucket(datetime(2026, 12, 8, 6, 0, tzinfo=timezone.utc)) == "2026-12-08T06"
    assert bucket(datetime(2026, 12, 8, 23, 59, tzinfo=timezone.utc)) == "2026-12-08T18"


def test_bucket_converts_to_utc_first():
    est = timezone(timedelta(hours=-5))
    assert bucket(datetime(2026, 12, 8, 1, 0, tzinfo=est)) == "2026-12-08T06"


def test_key_names_ats_slug_and_bucket():
    assert idempotency_key(COMPANIES[0], NOW) == "fetch:greenhouse:a:2026-12-08T06"


def test_enqueues_one_job_per_company(conn):
    assert enqueue_fetches(conn, COMPANIES, now=NOW) == (5, 0)
    rows = conn.execute("SELECT kind, payload->>'slug' FROM jobs ORDER BY id").fetchall()
    assert rows == [("fetch", s) for s in "abcde"]


def test_running_twice_in_one_bucket_creates_no_duplicates(conn):
    enqueue_fetches(conn, COMPANIES, now=NOW)
    assert enqueue_fetches(conn, COMPANIES, now=NOW + timedelta(hours=2)) == (0, 5)
    assert conn.execute("SELECT count(*) FROM jobs").fetchone()[0] == 5


def test_next_bucket_enqueues_again(conn):
    enqueue_fetches(conn, COMPANIES, now=NOW)
    assert enqueue_fetches(conn, COMPANIES, now=NOW + timedelta(hours=6)) == (5, 0)
    assert conn.execute("SELECT count(*) FROM jobs").fetchone()[0] == 10


def test_jobs_for_the_same_host_are_staggered_one_second_apart(conn):
    enqueue_fetches(conn, COMPANIES, now=NOW)
    offsets = {
        slug: (run_at - NOW).total_seconds()
        for slug, run_at in conn.execute("SELECT payload->>'slug', run_at FROM jobs")
    }
    assert [offsets[s] for s in "abc"] == [0, 1, 2]  # three greenhouse companies
    assert offsets["d"] == 0 and offsets["e"] == 0   # first on their own hosts
