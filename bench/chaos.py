"""Chaos test: kill workers at random while they drain a queue, then audit the result.

    python -m bench.chaos                         # 1,000 jobs, 4 workers
    python -m bench.chaos --jobs 200 --workers 2  # quick run

Runs in a throwaway Postgres container (never your dev database). Workers are real
subprocesses of `python -m pipeline.worker`, killed with TerminateProcess (the Windows
equivalent of kill -9: no cleanup, no goodbye) and immediately replaced.

What a pass means (exit code 0):
  * every job ended `done` or `dead`       -> nothing was lost
  * dead == 0                              -> max_attempts was high enough that kills alone never dead-letter a job
  * chaos_effects has exactly one row/job  -> every side effect was applied once
It also reports how many handler executions were duplicates. That number being > 0 is the
point: the queue is at-least-once, and idempotent handlers turn that into exactly-once effects.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import random
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pipeline import db, jobqueue

ROOT = Path(__file__).resolve().parent.parent

SETUP_SQL = """
CREATE TABLE chaos_executions (
    id      bigserial PRIMARY KEY,
    job_id  bigint NOT NULL,
    worker  text,
    attempt int,
    at      timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE chaos_effects (job_id bigint PRIMARY KEY);
"""


def spawn(url: str, name: str, lease: float) -> subprocess.Popen:
    env = {**os.environ, "DATABASE_URL": url}
    return subprocess.Popen(
        [
            sys.executable, "-m", "pipeline.worker",
            "--id", name,
            "--lease", str(lease),
            "--poll", "0.05",
            "--reap-interval", "1",
            "--handlers", "bench.chaos_handlers",
        ],
        cwd=ROOT,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def remaining(conn) -> int:
    return conn.execute("SELECT count(*) FROM jobs WHERE status IN ('queued', 'running')").fetchone()[0]


def run(url: str, jobs: int, workers: int, lease: float, kill_min: float, kill_max: float, timeout: float, seed: int | None) -> dict:
    rng = random.Random(seed)
    conn = db.connect(url)
    db.migrate(conn)
    conn.execute(SETUP_SQL)
    for i in range(jobs):
        jobqueue.enqueue(conn, "chaos", {"i": i}, max_attempts=100)

    counter = 0
    alive: dict[str, tuple[subprocess.Popen, float]] = {}

    def start_one():
        nonlocal counter
        counter += 1
        name = f"chaos-{counter}"
        alive[name] = (spawn(url, name, lease), time.monotonic())

    for _ in range(workers):
        start_one()

    started = time.monotonic()
    kills = 0
    next_kill = started + rng.uniform(kill_min, kill_max)
    timed_out = False
    try:
        while remaining(conn) > 0:
            if time.monotonic() - started > timeout:
                timed_out = True
                break
            if time.monotonic() >= next_kill:
                # Only kill workers that have had time to boot and claim work.
                candidates = [n for n, (_, t0) in alive.items() if time.monotonic() - t0 > 1.5]
                if candidates:
                    victim = rng.choice(candidates)
                    proc, _ = alive.pop(victim)
                    proc.kill()
                    proc.wait()
                    kills += 1
                    start_one()
                next_kill = time.monotonic() + rng.uniform(kill_min, kill_max)
            time.sleep(0.05)
    finally:
        for proc, _ in alive.values():
            proc.kill()
        for proc, _ in alive.values():
            proc.wait()
    elapsed = time.monotonic() - started

    q = lambda sql: conn.execute(sql).fetchone()[0]  # noqa: E731
    done = q("SELECT count(*) FROM jobs WHERE status = 'done'")
    dead = q("SELECT count(*) FROM jobs WHERE status = 'dead'")
    unfinished = q("SELECT count(*) FROM jobs WHERE status IN ('queued', 'running')")
    executions = q("SELECT count(*) FROM chaos_executions")
    effects = q("SELECT count(*) FROM chaos_effects")
    result = {
        "when": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "params": {"jobs": jobs, "workers": workers, "lease_seconds": lease, "kill_interval": [kill_min, kill_max], "seed": seed},
        "machine": {"platform": platform.platform(), "cpus": os.cpu_count(), "python": platform.python_version()},
        "seconds": round(elapsed, 1),
        "worker_kills": kills,
        "jobs_done": done,
        "jobs_dead": dead,
        "jobs_lost": jobs - done - dead,            # rows that vanished or never reached a terminal state
        "jobs_unfinished": unfinished,
        "jobs_retried_after_kill": q("SELECT count(*) FROM jobs WHERE attempts > 1"),
        "handler_executions": executions,
        "duplicate_executions": executions - q("SELECT count(DISTINCT job_id) FROM chaos_executions"),
        "side_effects_applied": effects,
        "job_runs_ok": q("SELECT count(*) FROM job_runs WHERE ok"),
        "timed_out": timed_out,
    }
    result["passed"] = (
        not timed_out
        and done == jobs
        and dead == 0
        and result["jobs_lost"] == 0
        and effects == jobs
    )
    conn.close()
    return result


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--jobs", type=int, default=1000)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--lease", type=float, default=3.0, help="short lease so dead workers are recovered quickly")
    p.add_argument("--kill-min", type=float, default=0.3)
    p.add_argument("--kill-max", type=float, default=1.0)
    p.add_argument("--timeout", type=float, default=300)
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--out", default=str(ROOT / "bench" / "results" / "chaos.json"))
    args = p.parse_args(argv)

    try:
        from testcontainers.community.postgres import PostgresContainer
    except ImportError:
        from testcontainers.postgres import PostgresContainer

    print(f"starting throwaway Postgres, {args.jobs} jobs, {args.workers} workers ...", flush=True)
    with PostgresContainer("postgres:16-alpine", driver=None) as pg:
        result = run(pg.get_connection_url(), args.jobs, args.workers, args.lease, args.kill_min, args.kill_max, args.timeout, args.seed)

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    print("\nPASS" if result["passed"] else "\nFAIL")
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
