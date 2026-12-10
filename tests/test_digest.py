from __future__ import annotations

import threading
from datetime import date, datetime, timedelta, timezone

import pytest

from pipeline.digest import MAX_CHARS, MAX_POSTINGS, Item, format_message, send_digest
from pipeline.models import Posting
from pipeline.store import sync_company

DAY = date(2026, 12, 9)
NOW = datetime(2026, 12, 9, 13, 5, tzinfo=timezone.utc)


def add_posting(conn, ext_id, title="Software Engineer Intern", company=None, first_seen=None):
    # One company per posting: sync_company treats each call as the company's whole board,
    # so reusing a company would close the postings added before it.
    company = company or f"co{ext_id}"
    sync_company(
        conn, "greenhouse", company,
        [Posting("greenhouse", ext_id, company, title, f"https://x/{ext_id}", company_name=company.title(), location="NYC")],
    )
    if first_seen is not None:
        conn.execute("UPDATE postings SET first_seen = %s WHERE external_id = %s", (first_seen, ext_id))


class Recorder:
    def __init__(self, fail_times=0):
        self.messages, self.fail_times = [], fail_times

    def __call__(self, message):
        if self.fail_times:
            self.fail_times -= 1
            raise RuntimeError("discord down")
        self.messages.append(message)


# ---------------------------------------------------------------- formatting


def test_format_lists_postings_with_links_suppressed_from_embedding():
    msg = format_message([Item("Acme", "SWE Intern", "NYC", "https://x/1")], DAY)
    assert "1 new" in msg and "**Acme**: SWE Intern (NYC) <https://x/1>" in msg


def test_format_empty_day():
    assert "nothing new" in format_message([], DAY)


def test_format_truncates_long_lists_and_stays_under_discord_limit():
    items = [Item("Acme" * 5, "A very long internship title " * 3, "Somewhere", f"https://x/{i}") for i in range(200)]
    msg = format_message(items, DAY, dead_jobs=2)
    assert len(msg) <= MAX_CHARS
    lines = msg.splitlines()
    assert "dead-letter" in lines[-1]                       # footer survives truncation
    assert lines[-2].startswith("...and ") and "more" in lines[-2]
    shown = [l for l in lines if l.startswith("- ")]
    assert all(l.endswith(">") for l in shown)              # no posting is cut in half
    assert f"...and {200 - len(shown)} more" in lines[-2]   # the count adds up


def test_format_warns_about_dead_jobs():
    assert "3 job(s) in the dead-letter queue" in format_message([], DAY, dead_jobs=3)
    assert "dead-letter" not in format_message([], DAY, dead_jobs=0)


# ---------------------------------------------------------------- sending


def test_digest_reports_new_internships_only(conn):
    add_posting(conn, "1", "Software Engineer Intern", first_seen=NOW - timedelta(hours=2))
    add_posting(conn, "2", "Senior Engineer", first_seen=NOW - timedelta(hours=2))        # not an intern role
    add_posting(conn, "3", "Data Intern", first_seen=NOW - timedelta(days=3))              # outside first window
    rec = Recorder()

    assert send_digest(conn, DAY, rec, now=NOW) == "sent"

    (message,) = rec.messages
    assert "Software Engineer Intern" in message
    assert "Senior Engineer" not in message and "Data Intern" not in message
    assert conn.execute("SELECT posting_count FROM digests_sent").fetchone()[0] == 1


def test_second_digest_for_the_same_day_sends_nothing(conn):
    add_posting(conn, "1", first_seen=NOW - timedelta(hours=1))
    rec = Recorder()
    assert send_digest(conn, DAY, rec, now=NOW) == "sent"
    assert send_digest(conn, DAY, rec, now=NOW + timedelta(minutes=1)) == "already_sent"
    assert len(rec.messages) == 1


def test_failed_send_leaves_no_record_so_the_retry_sends(conn):
    add_posting(conn, "1", first_seen=NOW - timedelta(hours=1))
    rec = Recorder(fail_times=1)

    with pytest.raises(RuntimeError):
        send_digest(conn, DAY, rec, now=NOW)
    assert conn.execute("SELECT count(*) FROM digests_sent").fetchone()[0] == 0

    assert send_digest(conn, DAY, rec, now=NOW) == "sent"
    assert len(rec.messages) == 1


def test_next_day_covers_only_postings_since_the_previous_window(conn):
    add_posting(conn, "1", "Intern A", first_seen=NOW - timedelta(hours=1))
    first = Recorder()
    send_digest(conn, DAY, first, now=NOW)

    add_posting(conn, "2", "Intern B", first_seen=NOW + timedelta(hours=3))
    second = Recorder()
    send_digest(conn, DAY + timedelta(days=1), second, now=NOW + timedelta(days=1))

    assert "Intern A" in first.messages[0]
    assert "Intern B" in second.messages[0] and "Intern A" not in second.messages[0]


def test_posting_seen_just_before_the_digest_runs_lands_in_the_next_window(conn):
    """A fetch that committed within the settle period must not be lost between windows."""
    add_posting(conn, "late", "Late Intern", first_seen=NOW - timedelta(minutes=5))
    first = Recorder()
    send_digest(conn, DAY, first, now=NOW)
    assert "Late Intern" not in first.messages[0]

    second = Recorder()
    send_digest(conn, DAY + timedelta(days=1), second, now=NOW + timedelta(days=1))
    assert "Late Intern" in second.messages[0]


def test_two_concurrent_digest_jobs_send_once(conn, pg_url):
    from pipeline import db

    add_posting(conn, "1", first_seen=NOW - timedelta(hours=1))
    rec, lock, outcomes = Recorder(), threading.Lock(), []

    def slow_send(message):
        # Hold the claimed row open long enough for the other job to collide with it.
        threading.Event().wait(0.3)
        with lock:
            rec(message)

    def job():
        c = db.connect(pg_url)
        try:
            outcomes.append(send_digest(c, DAY, slow_send, now=NOW))
        finally:
            c.close()

    threads = [threading.Thread(target=job) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert sorted(outcomes) == ["already_sent", "sent"]
    assert len(rec.messages) == 1
