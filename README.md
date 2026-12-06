# Internship Pipeline Engine

A personal backend that fetches internship postings from public job-board APIs
(Greenhouse, Lever, Ashby), dedupes them in Postgres, and (from Day 2) runs every
step as a job on a Postgres-backed queue written from scratch.

Public, keyless APIs only. No scraping, nothing behind a login.

## Status

| Day | Scope | State |
|---|---|---|
| 1 | Schema, 3 adapters, idempotent upsert, `closed_at` | done |
| 2–3 | Job queue: `SKIP LOCKED`, retries, dead-letter, reaper, fencing | next |
| 4 | Chaos test + load test | |
| 5 | Scheduler + daily Discord digest | |
| 6 | Optional: LLM tagging, applied/skip CLI, reminders | |
| 7 | Deploy, queue-health views, README numbers | |

## Run it

The virtualenv lives outside OneDrive so it doesn't sync thousands of files:
`C:\Users\lenovo\venvs\internship-pipeline`.

```powershell
docker compose up -d db                      # Postgres on localhost:5433
$py = "C:\Users\lenovo\venvs\internship-pipeline\Scripts\python.exe"
& $py -m pipeline.fetch                      # fetch all companies in companies.yaml
& $py -m pipeline.fetch --only stripe        # one company
& $py -m pytest -q                           # tests (needs Docker running)
```

Useful queries:

```sql
SELECT company, count(*) FROM postings WHERE closed_at IS NULL GROUP BY 1 ORDER BY 2 DESC;
SELECT company, title, url FROM intern_postings ORDER BY first_seen DESC LIMIT 20;
```

## Layout

```
companies.yaml        company list (config, not code)
sql/                  migrations, applied in filename order
pipeline/sources/     one adapter per ATS: url(slug) + pure parse(slug, json)
pipeline/store.py     the upsert and close-missing logic
pipeline/fetch.py     entry point (becomes a queue job on Day 2)
tests/                pytest against a real Postgres (testcontainers)
DECISIONS.md          design notes, written before the code they describe
```

## Numbers

Filled in only once measured. See the build plan for what to record.

| Metric | Value |
|---|---|
| Companies tracked | 25 |
| Postings ingested (first run, 2026-12-05) | 6,563 |
| Jobs/sec on 4 workers | TBD |
| Lost / duplicated effects under chaos | TBD |
