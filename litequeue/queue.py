"""A durable background job queue backed by a single SQLite file.

Jobs survive restarts, failed jobs retry with exponential backoff, and jobs
that keep failing move to a dead letter state you can inspect and retry.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import threading
import time
import traceback
import uuid
from dataclasses import dataclass
from typing import Callable

log = logging.getLogger("litequeue")

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    task TEXT NOT NULL,
    queue TEXT NOT NULL DEFAULT 'default',
    payload TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',      -- queued, running, done, dead
    priority INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    run_at REAL NOT NULL,
    created_at REAL NOT NULL,
    started_at REAL,
    finished_at REAL,
    locked_by TEXT,
    result TEXT,
    error TEXT
);
CREATE INDEX IF NOT EXISTS idx_jobs_ready ON jobs (status, queue, run_at, priority);
"""


@dataclass
class Job:
    id: str
    task: str
    queue: str
    args: list
    kwargs: dict
    status: str
    attempts: int
    max_retries: int
    result: object = None
    error: str | None = None

    @classmethod
    def from_row(cls, row):
        payload = json.loads(row["payload"])
        return cls(row["id"], row["task"], row["queue"], payload["args"], payload["kwargs"], row["status"],
                   row["attempts"], row["max_retries"], json.loads(row["result"]) if row["result"] else None,
                   row["error"])


class TaskQueue:
    def __init__(self, path: str = "queue.db", backoff_base: float = 2.0, visibility_timeout: float = 300.0):
        self.path = path
        self.backoff_base = backoff_base
        self.visibility_timeout = visibility_timeout
        self.tasks: dict[str, Callable] = {}
        self._local = threading.local()
        with self._conn() as con:
            con.executescript(SCHEMA)

    # ------------------------------------------------------------ connection
    def _conn(self) -> sqlite3.Connection:
        con = getattr(self._local, "con", None)
        if con is None:
            con = sqlite3.connect(self.path, timeout=30, isolation_level=None, check_same_thread=False)
            con.row_factory = sqlite3.Row
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("PRAGMA busy_timeout=30000")
            self._local.con = con
        return con

    # ------------------------------------------------------------ producer API
    def task(self, func: Callable | None = None, *, name: str | None = None, max_retries: int = 3,
             queue: str = "default"):
        """Register a function so it can be enqueued with func.delay(...) or queue.enqueue(...)."""

        def wrap(f):
            task_name = name or f"{f.__module__}.{f.__qualname__}"
            self.tasks[task_name] = f

            def delay(*args, _delay: float = 0, _priority: int = 0, **kwargs):
                return self.enqueue(task_name, *args, delay=_delay, priority=_priority, max_retries=max_retries,
                                    queue=queue, **kwargs)

            f.delay = delay
            f.task_name = task_name
            return f

        return wrap(func) if func else wrap

    def enqueue(self, task: str, *args, delay: float = 0, priority: int = 0, max_retries: int = 3,
                queue: str = "default", **kwargs) -> str:
        job_id = uuid.uuid4().hex
        now = time.time()
        payload = json.dumps({"args": list(args), "kwargs": kwargs}, default=str)
        self._conn().execute(
            "INSERT INTO jobs (id, task, queue, payload, priority, max_retries, run_at, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)", (job_id, task, queue, payload, priority, max_retries, now + delay, now))
        return job_id

    def get(self, job_id: str) -> Job | None:
        row = self._conn().execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return Job.from_row(row) if row else None

    # ------------------------------------------------------------ worker side
    def claim(self, worker_id: str, queues=("default",)) -> sqlite3.Row | None:
        """Atomically take the next ready job. BEGIN IMMEDIATE takes the write lock,
        so two workers can never claim the same job."""
        con = self._conn()
        now = time.time()
        placeholders = ",".join("?" for _ in queues)
        con.execute("BEGIN IMMEDIATE")
        try:
            # recover jobs whose worker died mid run
            con.execute("UPDATE jobs SET status='queued', locked_by=NULL WHERE status='running' AND started_at < ?",
                        (now - self.visibility_timeout,))
            row = con.execute(
                f"SELECT * FROM jobs WHERE status='queued' AND run_at <= ? AND queue IN ({placeholders}) "
                "ORDER BY priority DESC, run_at ASC LIMIT 1", (now, *queues)).fetchone()
            if row:
                con.execute("UPDATE jobs SET status='running', locked_by=?, started_at=?, attempts=attempts+1 "
                            "WHERE id=?", (worker_id, now, row["id"]))
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        return self._conn().execute("SELECT * FROM jobs WHERE id=?", (row["id"],)).fetchone() if row else None

    def execute(self, row: sqlite3.Row) -> bool:
        job = Job.from_row(row)
        func = self.tasks.get(job.task)
        con = self._conn()
        try:
            if func is None:
                raise LookupError(f"task {job.task!r} is not registered in this worker")
            result = func(*job.args, **job.kwargs)
            con.execute("UPDATE jobs SET status='done', finished_at=?, result=?, error=NULL, locked_by=NULL WHERE id=?",
                        (time.time(), json.dumps(result, default=str), job.id))
            log.info("job %s %s done", job.id[:8], job.task)
            return True
        except Exception as exc:  # noqa: BLE001
            err = f"{type(exc).__name__}: {exc}\n{traceback.format_exc(limit=5)}"
            if job.attempts > job.max_retries:
                con.execute("UPDATE jobs SET status='dead', finished_at=?, error=?, locked_by=NULL WHERE id=?",
                            (time.time(), err, job.id))
                log.error("job %s %s dead after %d attempts: %s", job.id[:8], job.task, job.attempts, exc)
            else:
                wait = self.backoff_base ** job.attempts
                con.execute("UPDATE jobs SET status='queued', run_at=?, error=?, locked_by=NULL WHERE id=?",
                            (time.time() + wait, err, job.id))
                log.warning("job %s %s failed (attempt %d), retrying in %.0fs", job.id[:8], job.task, job.attempts, wait)
            return False

    def run_worker(self, queues=("default",), concurrency: int = 1, poll_interval: float = 0.5,
                   stop_when_empty: bool = False, stop_event: threading.Event | None = None) -> int:
        """Process jobs until stopped. Returns the number of jobs processed."""
        stop_event = stop_event or threading.Event()
        processed = [0]
        lock = threading.Lock()

        def loop(n):
            worker_id = f"{uuid.uuid4().hex[:6]}-{n}"
            while not stop_event.is_set():
                row = self.claim(worker_id, queues)
                if row is None:
                    if stop_when_empty and not self.pending(queues):
                        return
                    time.sleep(poll_interval)
                    continue
                self.execute(row)
                with lock:
                    processed[0] += 1

        threads = [threading.Thread(target=loop, args=(i,), daemon=True) for i in range(concurrency)]
        for t in threads:
            t.start()
        try:
            for t in threads:
                t.join()
        except KeyboardInterrupt:
            stop_event.set()
            for t in threads:
                t.join()
        return processed[0]

    # ------------------------------------------------------------ admin
    def pending(self, queues=("default",)) -> int:
        placeholders = ",".join("?" for _ in queues)
        return self._conn().execute(
            f"SELECT COUNT(*) FROM jobs WHERE status IN ('queued','running') AND queue IN ({placeholders})",
            tuple(queues)).fetchone()[0]

    def stats(self) -> dict:
        rows = self._conn().execute("SELECT status, COUNT(*) FROM jobs GROUP BY status").fetchall()
        return {status: count for status, count in rows}

    def dead_jobs(self, limit=50) -> list[Job]:
        rows = self._conn().execute("SELECT * FROM jobs WHERE status='dead' ORDER BY finished_at DESC LIMIT ?",
                                    (limit,)).fetchall()
        return [Job.from_row(r) for r in rows]

    def retry_dead(self) -> int:
        cur = self._conn().execute("UPDATE jobs SET status='queued', attempts=0, run_at=?, error=NULL "
                                   "WHERE status='dead'", (time.time(),))
        return cur.rowcount

    def purge_done(self, older_than_seconds: float = 7 * 86400) -> int:
        cur = self._conn().execute("DELETE FROM jobs WHERE status='done' AND finished_at < ?",
                                   (time.time() - older_than_seconds,))
        return cur.rowcount
