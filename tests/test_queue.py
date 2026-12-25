import threading
import time

import pytest

from litequeue import TaskQueue
from litequeue.__main__ import main


@pytest.fixture()
def q(tmp_path):
    return TaskQueue(str(tmp_path / "q.db"), backoff_base=0.01)


def test_enqueue_and_process(q):
    @q.task
    def add(a, b):
        return a + b

    job_id = add.delay(2, 3)
    assert q.get(job_id).status == "queued"
    assert q.run_worker(stop_when_empty=True, poll_interval=0.01) == 1
    job = q.get(job_id)
    assert job.status == "done" and job.result == 5


def test_priority_order(q):
    order = []

    @q.task
    def record(x):
        order.append(x)

    record.delay("low")
    record.delay("high", _priority=10)
    record.delay("mid", _priority=5)
    q.run_worker(stop_when_empty=True, poll_interval=0.01)
    assert order == ["high", "mid", "low"]


def test_delayed_jobs_wait(q):
    @q.task
    def ping():
        return "pong"

    job_id = ping.delay(_delay=0.3)
    assert q.claim("w") is None
    time.sleep(0.35)
    row = q.claim("w")
    assert row["id"] == job_id


def test_retries_then_success(q):
    calls = {"n": 0}

    @q.task(max_retries=3)
    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("temporary")
        return "ok"

    job_id = flaky.delay()
    q.run_worker(stop_when_empty=True, poll_interval=0.01)
    job = q.get(job_id)
    assert job.status == "done" and job.attempts == 3


def test_dead_letter_and_retry(q):
    @q.task(max_retries=1)
    def broken():
        raise ValueError("always fails")

    job_id = broken.delay()
    q.run_worker(stop_when_empty=True, poll_interval=0.01)
    job = q.get(job_id)
    assert job.status == "dead" and job.attempts == 2 and "always fails" in job.error
    assert [j.id for j in q.dead_jobs()] == [job_id]
    assert q.retry_dead() == 1 and q.get(job_id).status == "queued"


def test_unregistered_task_goes_dead(q):
    job_id = q.enqueue("does.not.exist", max_retries=0)
    q.run_worker(stop_when_empty=True, poll_interval=0.01)
    assert q.get(job_id).status == "dead"


def test_no_double_processing_with_many_workers(q):
    seen, lock = [], threading.Lock()

    @q.task
    def work(i):
        with lock:
            seen.append(i)

    for i in range(200):
        work.delay(i)
    processed = q.run_worker(concurrency=6, stop_when_empty=True, poll_interval=0.01)
    assert processed == 200 and sorted(seen) == list(range(200))
    assert q.stats() == {"done": 200}


def test_crashed_worker_jobs_are_recovered(tmp_path):
    q = TaskQueue(str(tmp_path / "q.db"), visibility_timeout=0.1)

    @q.task
    def job():
        return 1

    job_id = job.delay()
    assert q.claim("crashed-worker")["id"] == job_id     # claimed, then the worker "dies"
    time.sleep(0.15)
    assert q.claim("healthy-worker")["id"] == job_id


def test_separate_queues(q):
    @q.task(queue="emails")
    def email():
        return "sent"

    email.delay()
    assert q.run_worker(queues=("default",), stop_when_empty=True, poll_interval=0.01) == 0
    assert q.run_worker(queues=("emails",), stop_when_empty=True, poll_interval=0.01) == 1


def test_cli_stats(q, capsys):
    q.enqueue("x")
    assert main(["stats", "--db", q.path]) == 0
    assert "queued" in capsys.readouterr().out
