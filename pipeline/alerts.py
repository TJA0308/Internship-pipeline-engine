"""Alerts: tell me about a matching internship as soon as it is fetched.

    python -m pipeline.alerts              # list open matching internships, newest first
    python -m pipeline.alerts --days 2     # only those first seen in the last 2 days

Which titles match is set in profile.yaml.

Sending works like the digest: claim the postings in `alerts_sent`, send, commit, all in one
transaction. A failed send rolls back so the retry sends again. Only postings that fit in
the message are claimed; the rest go out on the next run.
"""
from __future__ import annotations

import argparse
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable

import psycopg
import yaml

PROFILE_PATH = Path(__file__).resolve().parent.parent / "profile.yaml"
MAX_CHARS = 1900  # Discord's hard limit is 2000


@dataclass(frozen=True)
class Profile:
    include: tuple[str, ...]
    exclude: tuple[str, ...] = ()

    def matches(self, title: str) -> bool:
        def has(term: str) -> bool:
            return re.search(rf"(?<!\w){re.escape(term)}(?!\w)", title, re.IGNORECASE) is not None

        return any(map(has, self.include)) and not any(map(has, self.exclude))


def load_profile(path: Path = PROFILE_PATH) -> Profile:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    return Profile(tuple(data["include"]), tuple(data.get("exclude") or ()))


@dataclass(frozen=True)
class Match:
    id: int
    company: str
    title: str
    location: str | None
    url: str
    first_seen: datetime

    def line(self) -> str:
        where = f" ({self.location})" if self.location else ""
        return f"- **{self.company}**: {self.title}{where} <{self.url}>"


def open_matches(conn: psycopg.Connection, profile: Profile, *, unsent_only: bool = False) -> list[Match]:
    query = """
        SELECT id, coalesce(company_name, company), title, location, url, first_seen
        FROM intern_postings p
    """
    if unsent_only:
        # What a company already listed when it was first fetched is not news. Without this, a new
        # database or a newly added company would send every open role at once. Rows from one
        # sync share a first_seen, so "later than the company's earliest" means a later sync.
        query += """
            WHERE NOT EXISTS (SELECT 1 FROM alerts_sent a WHERE a.posting_id = p.id)
              AND p.first_seen > (SELECT min(c.first_seen) FROM postings c
                                  WHERE c.source = p.source AND c.company = p.company)
        """
    query += " ORDER BY first_seen DESC, id"
    return [m for m in (Match(*r) for r in conn.execute(query)) if profile.matches(m.title)]


def send_alerts(
    conn: psycopg.Connection, send: Callable[[str], None], profile: Profile, max_chars: int = MAX_CHARS
) -> int:
    """Send one message of not-yet-alerted matches. Returns how many it covered."""
    with conn.transaction():
        batch: list[Match] = []
        used = 80  # room for the heading
        for m in open_matches(conn, profile, unsent_only=True):
            if used + len(m.line()) + 1 > max_chars:
                break
            batch.append(m)
            used += len(m.line()) + 1
        if not batch:
            return 0

        # A concurrent sender blocks here on the same keys, then gets nothing back.
        claimed = {
            row[0]
            for row in conn.execute(
                "INSERT INTO alerts_sent (posting_id) SELECT unnest(%s::bigint[]) "
                "ON CONFLICT DO NOTHING RETURNING posting_id",
                ([m.id for m in batch],),
            )
        }
        batch = [m for m in batch if m.id in claimed]
        if batch:
            heading = f"**{len(batch)} new tech internship{'s' if len(batch) != 1 else ''}**"
            send("\n".join([heading, *(m.line() for m in batch)]))  # raises -> rollback -> retry
    return len(batch)


def main(argv: list[str] | None = None) -> int:
    from . import db

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--days", type=float, help="only postings first seen this recently")
    args = parser.parse_args(argv)

    with db.connect() as conn:
        matches = open_matches(conn, load_profile())
    if args.days is not None:
        cutoff = datetime.now().astimezone().timestamp() - args.days * 86400
        matches = [m for m in matches if m.first_seen.timestamp() >= cutoff]
    for m in matches:
        print(f"{m.first_seen:%b %d}  {m.company} | {m.title} | {m.location or '-'}\n        {m.url}")
    print(f"\n{len(matches)} open matching internship(s)")
    return 0


if __name__ == "__main__":
    import sys

    sys.stdout.reconfigure(errors="replace")
    raise SystemExit(main())
