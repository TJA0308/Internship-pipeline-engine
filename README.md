# Internship Pipeline Engine

![tests](https://github.com/TJA0308/Internship-pipeline-engine/actions/workflows/tests.yml/badge.svg)

A personal backend that fetches internship postings from public job-board APIs
(Greenhouse, Lever, Ashby), dedupes them in Postgres, and runs every step as a job on a
Postgres-backed queue written from scratch (`SELECT ... FOR UPDATE SKIP LOCKED`, leases,
retries with backoff, a dead-letter state, a reaper for crashed workers).

Public, keyless APIs only. No scraping, nothing behind a login.

## Status

| Piece | State |
|---|---|
| Fetch, normalise, dedupe, `closed_at` (3 ATS adapters, 25 companies) | done |
| Job queue (`pipeline/jobqueue.py`, `sql/002_jobs.sql`) | done |
| Worker loop, fetch handler, fetch-all enqueuer | done |
| Chaos test and load test (`bench/`) | done, results below |
| Scheduler | run on the real boards |
| Email or Discord alerts for new matching internships, optional daily Discord digest | built; no real message sent yet |
| Reminders, optional LLM tagging | planned |
| Docker packaging for a server ([DEPLOY.md](DEPLOY.md)) | done, not yet deployed |
| Queue-health views | planned |

## Setup

Needs Python 3.12+ and Docker.

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
docker compose up -d db          # Postgres on localhost:5433
```

## Run

```powershell
python -m pipeline.fetch                 # one-off: fetch every company directly (no queue)

python -m pipeline.enqueue_fetches       # enqueue one fetch job per company (idempotent per hour)
python -m pipeline.worker                # run a worker; start several in separate terminals
python -m pipeline.scheduler             # keeps fetches and alerts enqueued (idempotent)
python -m pipeline.alerts --days 2       # list new tech internships (filter: profile.yaml)

# Alerts, within about an hour of a posting appearing: create a Discord webhook and put it in .env as DISCORD_WEBHOOK_URL,
# then restart the workers
# Or by email: set ALERT_EMAIL_FROM and ALERT_EMAIL_PASSWORD in .env (see .env.example), then
# python -m pipeline.notify              # sends one test email

pytest -q                                # tests (starts a throwaway Postgres via Docker)
python -m bench.chaos                    # kill workers at random, audit for lost/duplicated work
python -m bench.load                     # 10,000 no-op jobs on 4 worker processes
```

`TEST_DATABASE_URL` can point the tests at an existing database, but only one whose name
contains `test`: the tests drop the whole schema.

Useful queries:

```sql
SELECT status, count(*) FROM jobs GROUP BY 1;
SELECT company, title, url FROM intern_postings ORDER BY first_seen DESC LIMIT 20;
```

## How it fits together

```
companies.yaml --> enqueue_fetches --> [ jobs table ] <-- worker (claim / heartbeat / complete|fail)
                                            ^                 |
                                  reaper requeues             v
                                  expired leases        handlers.fetch --> postings
```

- `pipeline/sources/` one adapter per ATS: `url(slug)` and a pure `parse(slug, json)`.
- `pipeline/store.py` the upsert and the close-missing logic.
- `pipeline/jobqueue.py` the queue. At-least-once delivery; every handler is idempotent.
- `pipeline/worker.py` poll loop, heartbeat thread, reaper, graceful shutdown.
- `pipeline/handlers.py` what each job `kind` does (fetch, alert, digest, noop).
- `pipeline/scheduler.py` enqueues fetches, alerts and the optional digest using deterministic idempotency keys, so two schedulers are harmless.
- `pipeline/alerts.py` sends new internships matching `profile.yaml`; postings found on a company's first fetch are skipped.
- `pipeline/digest.py` builds and sends the daily message; `UNIQUE (digest_date)` keeps it to one a day.
- `bench/` the chaos and load harnesses; results land in `bench/results/`.
- `DECISIONS.md` design notes, written before the code they describe.

## Numbers

Measured 2026-12-26 on one 20-CPU Windows 11 laptop, Postgres 16 in Docker on the same host.
The load test runs no-op jobs, so it measures the queue, not job work.

| Metric | Value |
|---|---|
| Companies tracked | 25 |
| Postings ingested (first run, 2026-12-05) | 6,563 |
| Jobs/sec, 10,000 no-op jobs on 4 workers | 845 |
| p99 claim latency | 4.66 ms |
| Chaos test, 1,000 jobs: worker kills / jobs lost | 29 / 0 |
| Chaos test: duplicate executions / side effects applied | 22 / 1,000 |
