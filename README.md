# Internship Pipeline Engine

![tests](https://github.com/TJA0308/Internship-pipeline-engine/actions/workflows/tests.yml/badge.svg)
![python](https://img.shields.io/badge/python-3.12%2B-blue)
![postgres](https://img.shields.io/badge/postgres-16-blue)

Watches 60 company job boards, emails you new tech internships with their apply links, and gives you a
local page to browse them and track what you applied to. Underneath is a
job queue written from scratch on Postgres: `SELECT ... FOR UPDATE SKIP LOCKED`, leases and heartbeats,
retries with backoff, a dead-letter state, and a reaper for crashed workers.

**Contents:** [How it works](#how-it-works) · [Alerts](#alerts) ·
[Browse and track](#browse-and-track-applications) · [Quick start](#quick-start) ·
[Operating it](#operating-it) · [Results](#results) · [Limits](#limits)

## How it works

```mermaid
flowchart LR
    S[scheduler] -- enqueue --> Q[(jobs table)]
    Q -- claim --> W[workers]
    W -- fetch --> B[Greenhouse, Lever,<br>Ashby APIs]
    W -- upsert --> P[(postings)]
    W -- alert --> M[Email or Discord]
    P --> U[local web page]
    U -- applied ticks --> A[(applications)]
```

1. The **scheduler** enqueues one fetch per company per hour and one alert job every 10 minutes. Each job
   has a deterministic key, so running two schedulers creates no duplicates.
2. **Workers** claim jobs with `SKIP LOCKED` and hold a lease, extended by a heartbeat. If a worker dies,
   the lease expires and another worker's reaper requeues the job.
3. A **fetch** upserts on `(source, external_id)` and marks roles that left the board as closed. An empty
   board closes only roles unseen for 7 days, so one bad response cannot close everything.
4. An **alert** job sends matching roles not sent before.
5. The **web page** lists open matches from the database and saves the ones you tick as applied.

Delivery is **at-least-once**, and every handler is written to be safe to run twice.

### Sources

Public, keyless job-board APIs only. No scraping, nothing behind a login.

| Board | Companies |
|---|---|
| Greenhouse (45) | Anthropic, Stripe, Databricks, Figma, Discord, Robinhood, Coinbase, Reddit, Scale AI, Brex, GitLab, Cloudflare, Vercel, Airbnb, Duolingo, Anduril, Waymo, Rocket Lab, Neuralink, Astranis, Lucid Motors, Pinterest, SpaceX, Lyft, Motional, Verkada, Figure, DoorDash, Jump Trading, Point72, Roblox, Instacart, Asana, Hudson River Trading, Epic Games, Riot Games, Datadog, Affirm, DRW, Appian, MongoDB, Samsara, Nuro, IMC, Pure Storage |
| Lever (3) | Palantir, Spotify, Zoox |
| Ashby (12) | Linear, Ramp, Notion, OpenAI, Vanta, Replit, Supabase, Perplexity, Skydio, Snowflake, Sierra, Benchling |

Companies are configuration: edit [`companies.yaml`](companies.yaml). Requests from each worker are limited
to one per second per host.

## Alerts

An email looks like this (made-up entries):

```text
Subject: 2 new tech internships

2 new tech internships
- Example Co: Software Engineer Intern (New York) <https://example.com/apply/1>
- Sample Labs: Machine Learning Intern (Remote) <https://example.com/apply/2>
```

- **Which roles:** titles that are internships and match [`profile.yaml`](profile.yaml).
- **No repeats:** each posting is recorded as sent in the same transaction as the send. A crash between
  sending and committing can repeat a message.
- **No first-run flood:** what a company already lists when first fetched is not treated as news.
- **Batching:** new matches are grouped into one message. There is at most one per 10-minute run, and
  none when nothing is new. There is no daily cap.
- **Timing:** usually within about an hour of a role appearing, while the scheduler and a worker are running.

To browse instead of waiting, `python -m pipeline.alerts` lists every open match with its link, and
`--days 2` narrows it to recent ones.

## Browse and track applications

`python -m pipeline.web --open` opens **<http://localhost:8777>**: every open match with its apply
link, search and a company filter. Tick a role once you have applied and pick the recruiting term. It
then moves to the Applied view, and stays there after the posting closes.

The link works only on the computer running the program, and only while it runs.

## Quick start

Needs Python 3.12+ and Docker.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1               # macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d db                  # Postgres on localhost:5433
python -m pipeline.db                    # create or update the tables and views
```

Then, in separate terminals:

```powershell
python -m pipeline.scheduler
python -m pipeline.worker                # start as many as you like
```

### Set up email alerts

1. Copy `.env.example` to `.env` (ignored by git).
2. Set `ALERT_EMAIL_FROM` and `ALERT_EMAIL_PASSWORD`. For Gmail, use an
   [app password](https://myaccount.google.com/apppasswords), not your account password.
3. Run `python -m pipeline.notify` to send a test email, then restart the workers.

For Discord instead, set `DISCORD_WEBHOOK_URL`. A once-a-day Discord digest is optional:
`python -m pipeline.scheduler --digest-hour-utc 13`.

To run it on a server, see [DEPLOY.md](DEPLOY.md).

## Operating it

```sql
SELECT * FROM queue_health;   -- one row: backlog, expired leases, dead jobs, recent failures
SELECT * FROM job_counts;     -- jobs by kind and status
SELECT * FROM dead_jobs;      -- what gave up, and its last error
```

A failed job is retried after about 30s, 1m, 2m, then 4m (each randomised by 50% either way), and is
dead-lettered after its fifth attempt.

## Results

Measured 2026-12-26 on one 20-CPU Windows 11 laptop, Postgres 16 in Docker on the same host.
The load test runs no-op jobs, so it measures the queue, not fetching.

| Test | Result |
|---|---|
| 10,000 no-op jobs, 4 worker processes | 845 jobs/sec, p99 claim latency 4.66 ms |
| 1,000 jobs while killing workers at random | 29 kills, 0 jobs lost |
| Same run: repeated executions | 22 duplicates, each side effect still applied exactly once |

Raw output is in [`bench/results/`](bench/results/). On 2026-12-31 the database held 6,323 open postings,
149 of them internships.
On 2027-01-01, with 60 companies, it held 19,952 open postings, 326 of them matching internships.

## Development

```powershell
pytest                       # starts a throwaway Postgres in Docker
python -m bench.chaos        # kill workers at random, then audit for lost or repeated work
python -m bench.load         # queue throughput and claim latency
```

`TEST_DATABASE_URL` can point the tests at an existing database, but only one whose name contains `test`:
the tests drop the whole schema.

| Path | What it does |
|---|---|
| [`pipeline/jobqueue.py`](pipeline/jobqueue.py) | Claim, heartbeat, complete, fail, reap |
| [`pipeline/worker.py`](pipeline/worker.py), [`scheduler.py`](pipeline/scheduler.py) | The long-running processes |
| [`pipeline/web.py`](pipeline/web.py) | The local page and applied tracking |
| [`pipeline/sources/`](pipeline/sources) | One adapter per job board |
| [`pipeline/store.py`](pipeline/store.py) | Upsert and close-missing logic |
| [`pipeline/alerts.py`](pipeline/alerts.py), [`notify.py`](pipeline/notify.py) | Matching and sending |
| [`sql/`](sql) | Schema and health views, applied in filename order |
| [`bench/`](bench), [`tests/`](tests) | Chaos test, load test and tests |
| [DECISIONS.md](DECISIONS.md) | Design decisions and their reasons |

## Limits

- Only the companies listed, and only boards on Greenhouse, Lever or Ashby.
- Matching is by title words. There is no location or degree-level filter beyond `exclude`.
- A role that opens and closes while the pipeline is off is missed.
- The web page has no login, so it only accepts connections from the computer it runs on.
- A company that lists nothing on its first fetch has its next batch treated as old news.
- Finished jobs are never deleted, so the jobs table keeps growing.
- Not deployed: it has only run on one laptop.
