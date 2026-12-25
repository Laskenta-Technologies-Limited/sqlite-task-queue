"""Command line.

    python -m litequeue worker examples.tasks --concurrency 4
    python -m litequeue stats --db queue.db
    python -m litequeue dead --db queue.db
    python -m litequeue retry-dead --db queue.db
"""

import argparse
import importlib
import logging
import sys

from .queue import TaskQueue


def main(argv=None):
    parser = argparse.ArgumentParser(prog="litequeue")
    sub = parser.add_subparsers(dest="cmd", required=True)
    w = sub.add_parser("worker", help="run a worker")
    w.add_argument("module", help="module that defines `queue` and its tasks, for example examples.tasks")
    w.add_argument("--concurrency", type=int, default=2)
    w.add_argument("--queues", nargs="*", default=["default"])
    w.add_argument("--burst", action="store_true", help="exit when the queue is empty")
    for name in ("stats", "dead", "retry-dead"):
        p = sub.add_parser(name)
        p.add_argument("--db", default="queue.db")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.cmd == "worker":
        module = importlib.import_module(args.module)
        queue = getattr(module, "queue")
        print(f"Worker started on {queue.path}, tasks: {', '.join(queue.tasks)}")
        n = queue.run_worker(tuple(args.queues), args.concurrency, stop_when_empty=args.burst)
        print(f"Processed {n} jobs")
        return 0
    queue = TaskQueue(args.db)
    if args.cmd == "stats":
        for status, count in sorted(queue.stats().items()):
            print(f"{status:<8} {count}")
    elif args.cmd == "dead":
        for job in queue.dead_jobs():
            print(f"{job.id}  {job.task}  attempts={job.attempts}\n    {job.error.splitlines()[0] if job.error else ''}")
    elif args.cmd == "retry-dead":
        print(f"Requeued {queue.retry_dead()} jobs")
    return 0


if __name__ == "__main__":
    sys.exit(main())
