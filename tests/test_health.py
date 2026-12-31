from __future__ import annotations

from datetime import timedelta


def insert(conn, status: str, run_in: str = "0 seconds", lease: str | None = None) -> None:
    conn.execute(
        "INSERT INTO jobs (kind, status, run_at, locked_until) "
        "VALUES ('noop', %s, now() + %s::interval, now() + %s::interval)",
        (status, run_in, lease),
    )


def health(conn) -> dict:
    cursor = conn.execute("SELECT * FROM queue_health")
    return dict(zip([c.name for c in cursor.description], cursor.fetchone()))


def test_empty_queue_is_all_zeros(conn):
    row = health(conn)
    assert [row[k] for k in ("queued", "due_now", "running", "expired_leases", "dead")] == [0] * 5
    assert row["oldest_due_wait"] is None and row["last_success"] is None


def test_counts_tell_stuck_from_waiting(conn):
    insert(conn, "queued", "-10 minutes")          # due, nobody has claimed it
    insert(conn, "queued", "1 hour")               # waiting for later: not stuck
    insert(conn, "running", lease="1 minute")      # healthy
    insert(conn, "running", lease="-1 minute")     # its worker is gone
    insert(conn, "dead")
    insert(conn, "done")

    row = health(conn)
    assert (row["queued"], row["due_now"], row["running"]) == (2, 1, 2)
    assert (row["expired_leases"], row["dead"]) == (1, 1)
    assert timedelta(minutes=10) <= row["oldest_due_wait"] < timedelta(minutes=11)


def test_runs_counts_and_dead_jobs(conn):
    insert(conn, "dead")
    job_id = conn.execute("SELECT id FROM jobs").fetchone()[0]
    conn.execute(
        "INSERT INTO job_runs (job_id, started_at, finished_at, ok) VALUES "
        "(%(j)s, now(), now(), true), (%(j)s, now(), now(), false), "
        "(%(j)s, now(), now() - interval '2 hours', false)",
        {"j": job_id},
    )

    row = health(conn)
    assert row["failures_last_hour"] == 1 and row["last_success"] is not None
    assert conn.execute("SELECT * FROM job_counts").fetchall() == [("noop", "dead", 1)]
    assert conn.execute("SELECT id FROM dead_jobs").fetchall() == [(job_id,)]
