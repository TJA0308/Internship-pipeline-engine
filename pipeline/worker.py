"""The worker: claims jobs from the queue and runs them.

    python -m pipeline.worker                       # default handlers (fetch, noop)
    python -m pipeline.worker --handlers my.module  # also load HANDLERS from my.module

How a job flows through here (each step maps to a queue function):

    claim()      -> we hold a lease on one job (locked_until = now + lease)
    handler()    -> does the work; a heartbeat thread extends the lease while it runs
    complete()   -> on success;  fail() -> on any Exception (queue decides retry vs dead)

Why a worker can safely die at any line: all state lives in Postgres. If we vanish, the
lease runs out, some worker's reaper requeues the job, and another worker runs it again.
That is why handlers must be idempotent (at-least-once delivery).

If the database connection drops, the worker exits instead of limping on. A supervisor
(docker/systemd/Railway restart policy, or the chaos harness) starts a fresh one.
"""
from __future__ import annotations

import argparse
import importlib
import logging
import os
import random
import signal
import socket
import threading
import time
from dataclasses import dataclass
from typing import Callable

import psycopg

from . import db, jobqueue
from .env import load_env
from .jobqueue import Job

log = logging.getLogger("worker")


@dataclass
class Context:
    """What a handler gets besides the job itself."""

    conn: psycopg.Connection
    lease_lost: threading.Event  # set if the heartbeat finds another worker now owns the job


Handler = Callable[[Job, Context], None]


class Worker:
    def __init__(
        self,
        handlers: dict[str, Handler],
        *,
        worker_id: str | None = None,
        database_url: str | None = None,
        lease_seconds: float = 120,
        poll_interval: float = 1.0,
        reap_interval: float = 30.0,
    ) -> None:
        self.handlers = handlers
        self.worker_id = worker_id or f"{socket.gethostname()}-{os.getpid()}"
        self.database_url = database_url
        self.lease_seconds = lease_seconds
        self.poll_interval = poll_interval
        self.reap_interval = reap_interval
        self.stop = threading.Event()
        self._conn: psycopg.Connection | None = None
        self._hb_conn: psycopg.Connection | None = None

    # -- connections -----------------------------------------------------------------

    @property
    def conn(self) -> psycopg.Connection:
        if self._conn is None:
            self._conn = db.connect(self.database_url)
        return self._conn

    @property
    def hb_conn(self) -> psycopg.Connection:
        # The heartbeat thread gets its own connection: the handler may be mid-query on
        # self.conn, and one connection runs one statement at a time.
        if self._hb_conn is None:
            self._hb_conn = db.connect(self.database_url)
        return self._hb_conn

    def close(self) -> None:
        for c in (self._conn, self._hb_conn):
            if c is not None:
                c.close()
        self._conn = self._hb_conn = None

    # -- main loop -------------------------------------------------------------------

    def run(self) -> None:
        log.info("worker %s started (lease=%ss poll=%ss)", self.worker_id, self.lease_seconds, self.poll_interval)
        next_reap = 0.0
        try:
            while not self.stop.is_set():
                if time.monotonic() >= next_reap:
                    # Every worker runs the reaper. That is safe: the reap UPDATE is idempotent,
                    # and it means a dead worker is cleaned up as long as any worker survives.
                    reaped = jobqueue.reap(self.conn)
                    if reaped:
                        log.warning("reaped %d job(s) with expired leases", reaped)
                    next_reap = time.monotonic() + self.reap_interval
                if not self.run_once():
                    # Idle: sleep with jitter so workers don't poll in lockstep. stop.wait()
                    # returns immediately when we are asked to shut down.
                    self.stop.wait(self.poll_interval * random.uniform(0.8, 1.2))
        finally:
            self.close()
            log.info("worker %s stopped", self.worker_id)

    def run_once(self) -> bool:
        """Claim and run at most one job. Returns False if there was nothing to do."""
        job = jobqueue.claim(self.conn, self.worker_id, self.lease_seconds)
        if job is None:
            return False
        self._execute(job)
        return True

    # -- running one job -------------------------------------------------------------

    def _execute(self, job: Job) -> None:
        lease_lost = threading.Event()
        hb_stop = threading.Event()
        hb = threading.Thread(target=self._heartbeat_loop, args=(job, lease_lost, hb_stop), daemon=True)
        hb.start()

        error: str | None = None
        started = time.monotonic()
        try:
            handler = self.handlers.get(job.kind)
            if handler is None:
                raise LookupError(f"no handler for job kind {job.kind!r}")
            handler(job, Context(self.conn, lease_lost))
        except Exception as exc:  # noqa: BLE001 - any handler failure is a retryable job failure
            error = f"{type(exc).__name__}: {exc}"[:2000]
        finally:
            hb_stop.set()
            hb.join()

        elapsed = time.monotonic() - started
        if error is None:
            owned = jobqueue.complete(self.conn, job)
            outcome = "done"
        else:
            owned = jobqueue.fail(self.conn, job, error)
            outcome = f"failed ({error})"

        if owned:
            log.info("job %d %s %s in %.2fs (attempt %d/%d)", job.id, job.kind, outcome, elapsed, job.attempts, job.max_attempts)
        else:
            # Our lease expired and the job belongs to someone else now. Their result wins;
            # ours is discarded. This is the fencing check in action.
            log.warning("job %d %s: lost the lease before finishing; result discarded", job.id, job.kind)

    def _heartbeat_loop(self, job: Job, lease_lost: threading.Event, stop: threading.Event) -> None:
        interval = self.lease_seconds / 3
        while not stop.wait(interval):
            try:
                if not jobqueue.heartbeat(self.hb_conn, job, self.lease_seconds):
                    lease_lost.set()
                    return
            except psycopg.Error:
                log.exception("heartbeat failed for job %d", job.id)
                return


def load_handlers(module_names: list[str]) -> dict[str, Handler]:
    handlers: dict[str, Handler] = {}
    for name in ["pipeline.handlers", *module_names]:
        handlers.update(importlib.import_module(name).HANDLERS)
    return handlers


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--id", dest="worker_id", help="worker name (default: host-pid)")
    parser.add_argument("--lease", type=float, default=120, help="lease seconds per claimed job")
    parser.add_argument("--poll", type=float, default=1.0, help="idle poll interval, seconds")
    parser.add_argument("--reap-interval", type=float, default=30.0, help="seconds between reaper runs")
    parser.add_argument("--handlers", action="append", default=[], metavar="MODULE", help="extra module exposing HANDLERS")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    load_env()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s",
    )

    worker = Worker(
        load_handlers(args.handlers),
        worker_id=args.worker_id,
        lease_seconds=args.lease,
        poll_interval=args.poll,
        reap_interval=args.reap_interval,
    )

    def request_stop(signum, _frame):
        log.info("signal %s received: finishing the current job, then exiting", signum)
        worker.stop.set()

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):  # SIGBREAK exists on Windows only
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), request_stop)

    worker.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
