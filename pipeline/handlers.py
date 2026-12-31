"""Job handlers: the work the queue's `kind` column dispatches to.

A handler is `(job, ctx) -> None`. Return normally = success. Raise = failure; the worker
records the error and the queue decides retry-with-backoff or dead-letter.

Every handler must be safe to run twice (the queue is at-least-once):
  fetch   -> upserts on (source, external_id); closing is a function of "seen in this sync"
  digest  -> UNIQUE (digest_date) row claimed in the same transaction as the send
  alert   -> alerts_sent primary key claimed in the same transaction as the send
  noop    -> does nothing
Later: reminder inserts a UNIQUE row *before* sending.
"""
from __future__ import annotations

import logging
import os
from datetime import date

from .alerts import load_profile, send_alerts
from .client import PoliteClient
from .config import Company
from .digest import send_digest
from .fetch import fetch_one
from .jobqueue import Job
from .notify import email_settings, send_discord, send_email
from .worker import Context

log = logging.getLogger("handlers")

# One HTTP client per worker process, so the per-host politeness delay is shared by every
# fetch job this process runs. (Across processes it is not shared: see enqueue_fetches.py.)
_client: PoliteClient | None = None


def _http() -> PoliteClient:
    global _client
    if _client is None:
        _client = PoliteClient()
    return _client


def handle_fetch(job: Job, ctx: Context) -> None:
    """payload: {"ats": "greenhouse", "slug": "stripe", "name": "Stripe"}"""
    p = job.payload
    company = Company(name=p.get("name", p["slug"]), ats=p["ats"], slug=p["slug"])
    # Exceptions (HTTP errors, malformed payloads) are deliberately NOT caught here: raising
    # is how a handler asks the queue for a retry. A wrong slug ends up dead-lettered.
    stats = fetch_one(ctx.conn, _http(), company)
    log.info(
        "fetched %s/%s: +%d new, %d existing, %d closed",
        company.ats, company.slug, stats.inserted, stats.existing, stats.closed,
    )


def handle_digest(job: Job, ctx: Context) -> None:
    """payload: {"date": "2026-12-09"}. Needs DISCORD_WEBHOOK_URL in the environment."""
    webhook = os.environ.get("DISCORD_WEBHOOK_URL")
    if not webhook:
        # Not an error: nothing is recorded, so setting the variable later still works tomorrow.
        log.warning("DISCORD_WEBHOOK_URL is not set; skipping digest %s", job.payload["date"])
        return
    outcome = send_digest(
        ctx.conn,
        date.fromisoformat(job.payload["date"]),
        lambda message: send_discord(webhook, message),
    )
    log.info("digest %s: %s", job.payload["date"], outcome)


def handle_alert(job: Job, ctx: Context) -> None:
    """Send newly seen matching internships, by email if it is set up, else to Discord."""
    email = email_settings()
    webhook = os.environ.get("DISCORD_WEBHOOK_URL")
    if email:
        # An email has no 2,000 character limit, so one can carry a long list.
        count = send_alerts(ctx.conn, lambda m: send_email(email, m), load_profile(), max_chars=20_000)
    elif webhook:
        count = send_alerts(ctx.conn, lambda m: send_discord(webhook, m), load_profile())
    else:
        log.warning("neither email nor DISCORD_WEBHOOK_URL is set; skipping alerts")
        return
    if count:
        log.info("alerted %d new internship(s)", count)


def handle_noop(job: Job, ctx: Context) -> None:
    return None


HANDLERS = {
    "fetch": handle_fetch,
    "digest": handle_digest,
    "alert": handle_alert,
    "noop": handle_noop,
}
