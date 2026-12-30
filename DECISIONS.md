# Design decisions

Short notes, written before or alongside the code they explain.

## Day 1: ingestion

**Store every posting, filter later.** Boards list hundreds of roles; only a few percent
are internships. Filtering at ingest would make `closed_at` detection wrong (a role that
changes title would look "closed"). So all rows are stored and `intern_postings` is a view.
The LLM tagger will replace the regex later.

**Dedupe = `UNIQUE (source, external_id)` + `ON CONFLICT DO UPDATE`.** Re-fetching is an
upsert that bumps `last_seen`. No read-then-write, so two concurrent fetches can't race into
a duplicate.

**Closing postings = "not touched by this sync".** `now()` is the transaction start time, so
every upsert in one `sync_company` call writes the same `last_seen`. Open rows for that
company with an older `last_seen` weren't in the fetch, so they get `closed_at`. Upsert and
close run in one transaction: a crash halfway leaves the table as it was.

**A failed fetch must never reach `sync_company`.** If it did, every posting would look
closed. `fetch_one` lets the HTTP error propagate; on Day 2 that becomes a normal job retry.

**An empty board closes only stale postings.** One empty response is more likely an API glitch
than every role closing at once, so recent rows stay open. But Spotify's Lever board stayed
empty for three weeks and left 110 postings showing as open. Rows unseen for 7 days now close
on an empty fetch, and reopen if they come back.

**Raw SQL, no ORM.** Every query here has to be explainable, and the Day 2 locking queries
cannot be hidden behind an ORM.

**Politeness lives in one place** (`PoliteClient`): one request per second per host,
`Retry-After` honoured on 429, small bounded retry on 5xx. User-Agent says what this is.

## Day 2: to write before coding the queue

Answer these in this file first:

1. What exactly is the claim query, and why does `SKIP LOCKED` make it safe?
2. What does `finish` check so a worker with an expired lease can't overwrite the job?
3. When the reaper requeues a job, does it count as an attempt? What stops a poison job
   looping forever?
4. What is each job kind's idempotency story (fetch, digest, later tag and reminder)?
5. What is the backoff formula and the jitter, and why jitter?
