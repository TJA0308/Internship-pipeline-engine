"""The handler the chaos test runs.

It does the two things that make delivery guarantees visible:

  chaos_executions  append-only: one row every time a handler *starts*, so a job that is
                    killed and re-run shows up twice. This counts at-least-once duplicates.
  chaos_effects     the "real" side effect, made idempotent with UNIQUE (job_id) +
                    ON CONFLICT DO NOTHING. This must end with exactly one row per job.
"""
from __future__ import annotations

import random
import time

from pipeline.jobqueue import Job
from pipeline.worker import Context


def handle_chaos(job: Job, ctx: Context) -> None:
    ctx.conn.execute(
        "INSERT INTO chaos_executions (job_id, worker, attempt) VALUES (%s, %s, %s)",
        (job.id, job.locked_by, job.attempts),
    )
    time.sleep(random.uniform(0.02, 0.08))  # "work", long enough for a kill to land mid-job
    ctx.conn.execute(
        "INSERT INTO chaos_effects (job_id) VALUES (%s) ON CONFLICT (job_id) DO NOTHING",
        (job.id,),
    )


HANDLERS = {"chaos": handle_chaos}
