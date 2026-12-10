"""The daily digest: new internship postings since the last one, sent to Discord.

    python -m pipeline.digest              # preview the last 24h on stdout (sends and records nothing)
    python -m pipeline.digest --hours 120  # preview a longer window

Sending is exactly-once-ish by construction:

  * `digests_sent` has UNIQUE (digest_date). We insert today's row, send, and commit, all in one
    transaction. A second job for the same date blocks on that insert until the first
    finishes, then sees the conflict and does nothing.
  * If sending fails, the transaction rolls back, so the row disappears and the job's retry
    sends again. Nothing is "used up" by a failed attempt.
  * The one gap: crashing *after* Discord accepted the message but *before* the commit makes
    the retry send a second copy. For a digest a rare duplicate is better than a silent miss,
    so that is the trade made here. (Reminders, which can spam, invert it: they record first.)
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Callable

import psycopg

# Postings first seen in the last few minutes may belong to a fetch that has not committed
# yet. Each window therefore ends a little in the past (see sql/003_digests.sql).
SETTLE = timedelta(minutes=15)
FIRST_WINDOW = timedelta(hours=24)
MAX_POSTINGS = 15
MAX_CHARS = 1900  # Discord's hard limit is 2000


@dataclass(frozen=True)
class Item:
    company: str
    title: str
    location: str | None
    url: str


def find_new(conn: psycopg.Connection, since: datetime, until: datetime) -> list[Item]:
    rows = conn.execute(
        """
        SELECT coalesce(company_name, company), title, location, url
        FROM intern_postings
        WHERE first_seen > %s AND first_seen <= %s
        ORDER BY 1, 2
        """,
        (since, until),
    ).fetchall()
    return [Item(*r) for r in rows]


def dead_job_count(conn: psycopg.Connection) -> int | None:
    """Jobs in the dead-letter state, or None if the queue tables don't exist yet."""
    if conn.execute("SELECT to_regclass('public.jobs')").fetchone()[0] is None:
        return None
    return conn.execute("SELECT count(*) FROM jobs WHERE status = 'dead'").fetchone()[0]


def format_message(items: list[Item], day: date, dead_jobs: int | None = None) -> str:
    footer = [f"Warning: {dead_jobs} job(s) in the dead-letter queue"] if dead_jobs else []
    if not items:
        return "\n".join([f"**Internship digest, {day:%b %d}**: nothing new", *footer])

    lines = [f"**Internship digest, {day:%b %d}**: {len(items)} new"]
    # Reserve room for the "and N more" line and the footer, then add whole postings only
    # while they fit: cutting a line in half would break its link.
    reserve = 80 + sum(len(f) + 1 for f in footer)
    used = len(lines[0])
    shown = 0
    for it in items[:MAX_POSTINGS]:
        where = f" ({it.location})" if it.location else ""
        line = f"- **{it.company}**: {it.title}{where} <{it.url}>"
        if used + len(line) + 1 + reserve > MAX_CHARS:
            break
        lines.append(line)
        used += len(line) + 1
        shown += 1
    if shown < len(items):
        lines.append(f"...and {len(items) - shown} more (SELECT * FROM intern_postings)")
    return "\n".join([*lines, *footer])


def send_digest(
    conn: psycopg.Connection,
    digest_date: date,
    send: Callable[[str], None],
    now: datetime | None = None,
) -> str:
    """Returns 'sent' or 'already_sent'. Raises whatever `send` raises (job retry)."""
    now = now or datetime.now(timezone.utc)
    window_end = now - SETTLE
    with conn.transaction():
        # Claim the date first: concurrent jobs for the same date queue up behind this INSERT.
        claimed = conn.execute(
            """
            INSERT INTO digests_sent (digest_date, window_end) VALUES (%s, %s)
            ON CONFLICT (digest_date) DO NOTHING
            RETURNING digest_date
            """,
            (digest_date, window_end),
        ).fetchone()
        if claimed is None:
            return "already_sent"

        previous_end = conn.execute(
            "SELECT max(window_end) FROM digests_sent WHERE digest_date <> %s", (digest_date,)
        ).fetchone()[0]
        since = previous_end or (window_end - FIRST_WINDOW)

        items = find_new(conn, since, window_end)
        send(format_message(items, digest_date, dead_job_count(conn)))  # raises -> rollback -> retry
        conn.execute("UPDATE digests_sent SET posting_count = %s WHERE digest_date = %s", (len(items), digest_date))
    return "sent"


def main(argv: list[str] | None = None) -> int:
    from . import db

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--hours", type=float, default=24, help="how far back to preview")
    args = parser.parse_args(argv)

    now = datetime.now(timezone.utc)
    with db.connect() as conn:
        items = find_new(conn, now - timedelta(hours=args.hours), now)
        print(format_message(items, now.date(), dead_job_count(conn)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
