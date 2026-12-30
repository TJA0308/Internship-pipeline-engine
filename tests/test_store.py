from __future__ import annotations

from dataclasses import replace

from pipeline.models import Posting
from pipeline.store import sync_company


def make(ext_id: str, title: str = "Software Engineer Intern", company: str = "acme") -> Posting:
    return Posting(
        source="greenhouse",
        external_id=ext_id,
        company=company,
        title=title,
        url=f"https://example.com/{ext_id}",
        location="Remote",
        description="desc",
    )


def count(conn, where: str = "true") -> int:
    return conn.execute(f"SELECT count(*) FROM postings WHERE {where}").fetchone()[0]


def test_running_twice_leaves_row_count_unchanged(conn):
    board = [make("1"), make("2"), make("3")]

    first = sync_company(conn, "greenhouse", "acme", board)
    assert (first.inserted, first.existing, first.closed) == (3, 0, 0)
    assert count(conn) == 3

    second = sync_company(conn, "greenhouse", "acme", board)
    assert (second.inserted, second.existing, second.closed) == (0, 3, 0)
    assert count(conn) == 3


def test_resync_bumps_last_seen_but_keeps_first_seen(conn):
    sync_company(conn, "greenhouse", "acme", [make("1")])
    first_seen, last_seen = conn.execute("SELECT first_seen, last_seen FROM postings").fetchone()

    sync_company(conn, "greenhouse", "acme", [make("1")])
    first_seen2, last_seen2 = conn.execute("SELECT first_seen, last_seen FROM postings").fetchone()

    assert first_seen2 == first_seen
    assert last_seen2 > last_seen


def test_missing_posting_gets_closed_at(conn):
    sync_company(conn, "greenhouse", "acme", [make("1"), make("2")])
    stats = sync_company(conn, "greenhouse", "acme", [make("1")])

    assert stats.closed == 1
    assert count(conn, "external_id = '2' AND closed_at IS NOT NULL") == 1
    assert count(conn, "external_id = '1' AND closed_at IS NULL") == 1


def test_closed_posting_reopens_when_it_returns(conn):
    sync_company(conn, "greenhouse", "acme", [make("1"), make("2")])
    sync_company(conn, "greenhouse", "acme", [make("1")])
    sync_company(conn, "greenhouse", "acme", [make("1"), make("2")])

    assert count(conn, "closed_at IS NOT NULL") == 0
    assert count(conn) == 2


def test_closing_is_scoped_to_one_company(conn):
    sync_company(conn, "greenhouse", "acme", [make("1")])
    sync_company(conn, "greenhouse", "other", [make("9", company="other")])

    # acme's board becomes just a new posting; other's must be untouched.
    sync_company(conn, "greenhouse", "acme", [make("2")])

    assert count(conn, "company = 'other' AND closed_at IS NULL") == 1
    assert count(conn, "company = 'acme' AND external_id = '1' AND closed_at IS NOT NULL") == 1


def test_empty_board_does_not_close_everything(conn):
    sync_company(conn, "greenhouse", "acme", [make("1"), make("2")])
    stats = sync_company(conn, "greenhouse", "acme", [])

    assert stats.skipped_close is True
    assert count(conn, "closed_at IS NOT NULL") == 0


def age(conn, days: int) -> None:
    conn.execute("UPDATE postings SET last_seen = now() - make_interval(days => %s)", (days,))


def test_board_that_stays_empty_eventually_closes_its_postings(conn):
    sync_company(conn, "greenhouse", "acme", [make("1"), make("2")])
    sync_company(conn, "greenhouse", "other", [make("9", company="other")])
    age(conn, 8)

    stats = sync_company(conn, "greenhouse", "acme", [])

    assert stats.closed == 2
    assert count(conn, "company = 'acme' AND closed_at IS NULL") == 0
    assert count(conn, "company = 'other' AND closed_at IS NULL") == 1


def test_recently_seen_postings_survive_an_empty_board(conn):
    sync_company(conn, "greenhouse", "acme", [make("1")])
    age(conn, 6)

    assert sync_company(conn, "greenhouse", "acme", []).closed == 0
    assert count(conn, "closed_at IS NULL") == 1


def test_changed_content_updates_row_and_hash(conn):
    original = make("1")
    sync_company(conn, "greenhouse", "acme", [original])
    old_hash = conn.execute("SELECT content_hash FROM postings").fetchone()[0]

    sync_company(conn, "greenhouse", "acme", [replace(original, title="Staff Engineer")])
    title, new_hash = conn.execute("SELECT title, content_hash FROM postings").fetchone()

    assert title == "Staff Engineer"
    assert new_hash != old_hash
    assert count(conn) == 1


def test_failed_sync_rolls_back(conn):
    """A crash halfway through a sync must leave the table as it was."""
    sync_company(conn, "greenhouse", "acme", [make("1")])

    bad = replace(make("2"), title=None)  # violates NOT NULL on title
    try:
        sync_company(conn, "greenhouse", "acme", [make("3"), bad])
    except Exception:
        pass

    assert count(conn) == 1
    assert count(conn, "closed_at IS NOT NULL") == 0


def test_intern_view_filters_titles(conn):
    sync_company(
        conn,
        "greenhouse",
        "acme",
        [make("1", "Software Engineer Intern"), make("2", "Senior Engineer"), make("3", "Data Co-op"), make("4", "International Sales")],
    )
    titles = {r[0] for r in conn.execute("SELECT title FROM intern_postings")}
    assert titles == {"Software Engineer Intern", "Data Co-op"}
