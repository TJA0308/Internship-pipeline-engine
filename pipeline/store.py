from __future__ import annotations

from dataclasses import dataclass

import psycopg

from .models import Posting

# The whole dedupe story is this one statement.
#
# UNIQUE (source, external_id) makes a second insert of the same posting conflict.
# DO UPDATE then refreshes the row instead of failing or duplicating, and sets
# closed_at = NULL so a posting that comes back after disappearing is reopened.
#
# `xmax = 0` is true only for rows this statement freshly inserted (an updated row
# carries the updating transaction's id in xmax). That lets us count new vs existing
# without a second query.
#
# now() is the *transaction* start time: every row upserted in one sync_company()
# call gets the identical last_seen, which the close step below relies on.
UPSERT = """
INSERT INTO postings
    (source, external_id, company, company_name, title, location, url, description, content_hash)
VALUES
    (%(source)s, %(external_id)s, %(company)s, %(company_name)s, %(title)s,
     %(location)s, %(url)s, %(description)s, %(content_hash)s)
ON CONFLICT (source, external_id) DO UPDATE SET
    company_name = EXCLUDED.company_name,
    title        = EXCLUDED.title,
    location     = EXCLUDED.location,
    url          = EXCLUDED.url,
    description  = EXCLUDED.description,
    content_hash = EXCLUDED.content_hash,
    last_seen    = now(),
    closed_at    = NULL
RETURNING (xmax = 0) AS inserted
"""

# Anything for this company that is still open but was NOT touched by the upserts
# above (so its last_seen is older than this transaction's now()) is gone from the board.
CLOSE_MISSING = """
UPDATE postings
SET closed_at = now()
WHERE source = %s
  AND company = %s
  AND closed_at IS NULL
  AND last_seen < now()
"""

# An empty board is usually a glitch, so it closes nothing at first. One that stays empty
# is real (a company that moved job systems, say), so rows unseen for this long are closed.
STALE_AFTER_DAYS = 7

CLOSE_STALE = """
UPDATE postings
SET closed_at = now()
WHERE source = %s
  AND company = %s
  AND closed_at IS NULL
  AND last_seen < now() - make_interval(days => %s)
"""


@dataclass
class SyncStats:
    inserted: int = 0
    existing: int = 0         # re-fetched rows: duplicates prevented
    closed: int = 0
    skipped_close: bool = False


def sync_company(conn: psycopg.Connection, source: str, company: str, postings: list[Posting]) -> SyncStats:
    """Upsert one company's full board and close what disappeared, atomically.

    Must only be called with the result of a *successful, complete* fetch: a failed
    fetch must raise before reaching here, otherwise every posting would look closed.
    """
    stats = SyncStats()
    with conn.transaction():
        for p in postings:
            row = conn.execute(
                UPSERT,
                {
                    "source": p.source,
                    "external_id": p.external_id,
                    "company": p.company,
                    "company_name": p.company_name,
                    "title": p.title,
                    "location": p.location,
                    "url": p.url,
                    "description": p.description,
                    "content_hash": p.content_hash,
                },
            ).fetchone()
            if row[0]:
                stats.inserted += 1
            else:
                stats.existing += 1

        if postings:
            stats.closed = conn.execute(CLOSE_MISSING, (source, company)).rowcount
        else:
            # Only long-unseen rows close; recent ones survive a glitch.
            stats.skipped_close = True
            stats.closed = conn.execute(CLOSE_STALE, (source, company, STALE_AFTER_DAYS)).rowcount
    return stats
