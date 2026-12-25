# sqlite-task-queue (litequeue)

![tests](https://github.com/Laskenta-Technologies-Limited/sqlite-task-queue/actions/workflows/ci.yml/badge.svg)
![python](https://img.shields.io/badge/python-3.10%2B-blue)
![dependencies](https://img.shields.io/badge/dependencies-none-brightgreen)

Durable background jobs for Python apps with nothing but the standard library and a single SQLite file. No Redis, no RabbitMQ, no extra server to pay for or babysit.

Perfect for small and medium apps on one VPS: send emails, charge cards, generate reports and call slow APIs without blocking your web requests.

Built by [Laskenta Technologies Limited](https://laskentatech.pro).

## Features

* **Durable:** jobs live in SQLite (WAL mode) and survive restarts and crashes
* **Safe concurrency:** jobs are claimed inside `BEGIN IMMEDIATE` transactions, so two workers never run the same job (tested with 6 threads and 200 jobs)
* **Retries with exponential backoff**, then a **dead letter** state you can inspect and requeue
* **Priorities**, **delayed jobs** and **named queues**
* **Crash recovery:** jobs stuck in `running` after the visibility timeout go back to the queue
* **Results stored** as JSON and retrievable by job id
* **CLI** for workers, stats, dead jobs and requeueing

## Quick start

```bash
git clone https://github.com/Laskenta-Technologies-Limited/sqlite-task-queue.git
cd sqlite-task-queue

python examples/enqueue_demo.py
python -m litequeue worker examples.tasks --concurrency 4 --queues default reports --burst
python -m litequeue stats
```

## Define and enqueue tasks

```python
from litequeue import TaskQueue

queue = TaskQueue("queue.db")

@queue.task(max_retries=5)
def charge_subscription(customer_id: str, amount_kobo: int):
    ...  # call your payment provider
    return {"status": "charged"}

job_id = charge_subscription.delay("CUS001", 500_000)            # run as soon as possible
charge_subscription.delay("CUS002", 500_000, _priority=10)       # jump the line
charge_subscription.delay("CUS003", 500_000, _delay=3600)        # run in one hour

print(queue.get(job_id).status, queue.get(job_id).result)
```

## Run workers

```bash
python -m litequeue worker myapp.tasks --concurrency 4
```

Or in code: `queue.run_worker(concurrency=4)`.

On a Linux server, keep it running with systemd:

```ini
[Service]
WorkingDirectory=/var/www/myapp
ExecStart=/var/www/myapp/.venv/bin/python -m litequeue worker myapp.tasks --concurrency 4
Restart=always
```

## Inspect failures

```bash
python -m litequeue dead          # list dead jobs with the first line of the error
python -m litequeue retry-dead    # send them back to the queue after you fix the bug
```

## When to use something bigger

A single SQLite file comfortably handles the job volume of most single server apps. If you need workers spread across many servers, use Celery or RQ with Redis. Until then, this keeps your stack simple.

## Tests

```bash
pip install pytest
pytest -q
```

## License

MIT, Copyright 2026 Laskenta Technologies Limited. A star helps other developers keep their stacks simple too.
