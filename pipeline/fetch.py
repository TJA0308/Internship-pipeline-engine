"""Day 1 entry point: fetch every company in companies.yaml and sync it into Postgres.

    python -m pipeline.fetch                 # all companies
    python -m pipeline.fetch --only stripe   # one slug

On Day 2 the body of fetch_one() becomes a queue job; nothing in here needs to change.
"""
from __future__ import annotations

import argparse
import sys

import httpx

from . import db
from .client import PoliteClient
from .config import Company, load_companies
from .models import Posting
from .sources import ADAPTERS
from .store import SyncStats, sync_company


def fetch_postings(client: PoliteClient, company: Company) -> list[Posting]:
    adapter = ADAPTERS[company.ats]
    payload = client.get_json(adapter.url(company.slug))
    return adapter.parse(company.slug, payload)


def fetch_one(conn, client: PoliteClient, company: Company) -> SyncStats:
    postings = fetch_postings(client, company)
    return sync_company(conn, company.ats, company.slug, postings)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--only", help="only fetch this slug")
    args = parser.parse_args(argv)

    companies = load_companies()
    if args.only:
        companies = [c for c in companies if c.slug == args.only]
        if not companies:
            print(f"no company with slug {args.only!r} in companies.yaml", file=sys.stderr)
            return 2

    client = PoliteClient()
    failures = 0
    totals = SyncStats()
    with db.connect() as conn:
        db.migrate(conn)
        for company in companies:
            try:
                stats = fetch_one(conn, client, company)
            except (httpx.HTTPError, KeyError, ValueError) as exc:
                failures += 1
                print(f"[{company.ats:<10}] {company.slug:<12} FAILED: {exc!r}")
                continue
            totals.inserted += stats.inserted
            totals.existing += stats.existing
            totals.closed += stats.closed
            note = "  (empty board: only stale rows closed)" if stats.skipped_close else ""
            print(
                f"[{company.ats:<10}] {company.slug:<12} "
                f"+{stats.inserted:<4} new  {stats.existing:<4} existing  {stats.closed:<3} closed{note}"
            )
    client.close()
    print(
        f"\ntotal: +{totals.inserted} new, {totals.existing} existing, "
        f"{totals.closed} closed, {failures} failed of {len(companies)} companies"
    )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
