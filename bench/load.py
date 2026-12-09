"""Load test: how fast does the queue itself move jobs?

    python -m bench.load                      # 10,000 no-op jobs, 4 worker processes
    python -m bench.load --jobs 2000 --workers 2

Each worker is a separate OS process looping `claim() -> complete()` with no handler work,
so this measures the queue (Postgres round trips and locking), not the jobs. Each claim()
call is timed individually to get claim latency percentiles.

Caveats worth stating next to any number you publish: it runs on one machine, Postgres is
in Docker on the same host, and the jobs do nothing. Real throughput is bounded by what
handlers do (a fetch takes seconds), not by the queue.
"""
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import platform
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

from pipeline import db, jobqueue

ROOT = Path(__file__).resolve().parent.parent


def worker_proc(url: str, name: str, go, results) -> None:
    conn = db.connect(url)
    latencies: list[float] = []
    go.wait()
    while True:
        t0 = time.perf_counter()
        job = jobqueue.claim(conn, name)
        dt = time.perf_counter() - t0
        if job is None:
            break
        latencies.append(dt)
        jobqueue.complete(conn, job)
    results.put((name, len(latencies), latencies, time.time()))
    conn.close()


def percentile(sorted_values: list[float], pct: float) -> float:
    idx = min(len(sorted_values) - 1, max(0, round(pct / 100 * len(sorted_values)) - 1))
    return sorted_values[idx]


def run(url: str, jobs: int, workers: int) -> dict:
    conn = db.connect(url)
    db.migrate(conn)
    # Bulk-insert directly: enqueue() one at a time would measure inserts, not the queue.
    conn.execute(
        "INSERT INTO jobs (kind, payload) SELECT 'noop', jsonb_build_object('i', g) FROM generate_series(1, %s) g",
        (jobs,),
    )

    ctx = mp.get_context("spawn")
    go, results = ctx.Event(), ctx.Queue()
    procs = [ctx.Process(target=worker_proc, args=(url, f"load-{i}", go, results)) for i in range(workers)]
    for p in procs:
        p.start()
    time.sleep(2.0)  # let every process connect before the clock starts
    t0 = time.time()
    go.set()
    collected = [results.get() for _ in procs]
    for p in procs:
        p.join()

    wall = max(end for *_, end in collected) - t0
    latencies = sorted(l for _, _, ls, _ in collected for l in ls)
    done = conn.execute("SELECT count(*) FROM jobs WHERE status = 'done'").fetchone()[0]
    runs = conn.execute("SELECT count(*) FROM job_runs WHERE ok").fetchone()[0]
    conn.close()

    ms = lambda s: round(s * 1000, 2)  # noqa: E731
    result = {
        "when": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "params": {"jobs": jobs, "workers": workers},
        "machine": {"platform": platform.platform(), "cpus": os.cpu_count(), "python": platform.python_version()},
        "seconds": round(wall, 2),
        "jobs_per_second": round(jobs / wall, 1),
        "claim_latency_ms": {
            "p50": ms(percentile(latencies, 50)),
            "p95": ms(percentile(latencies, 95)),
            "p99": ms(percentile(latencies, 99)),
            "max": ms(latencies[-1]),
            "mean": ms(statistics.fmean(latencies)),
        },
        "per_worker_jobs": {name: n for name, n, *_ in sorted(collected)},
        "jobs_done": done,
        "job_runs_ok": runs,
    }
    result["passed"] = done == jobs and runs == jobs and sum(n for _, n, *_ in collected) == jobs
    return result


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--jobs", type=int, default=10_000)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--out", default=str(ROOT / "bench" / "results" / "load.json"))
    args = p.parse_args(argv)

    try:
        from testcontainers.community.postgres import PostgresContainer
    except ImportError:
        from testcontainers.postgres import PostgresContainer

    print(f"starting throwaway Postgres, {args.jobs} no-op jobs, {args.workers} workers ...", flush=True)
    with PostgresContainer("postgres:16-alpine", driver=None) as pg:
        result = run(pg.get_connection_url(), args.jobs, args.workers)

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    print("\nPASS" if result["passed"] else "\nFAIL")
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
