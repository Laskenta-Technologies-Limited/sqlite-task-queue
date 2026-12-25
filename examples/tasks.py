"""Example tasks for a typical web app.

Terminal 1:  python -m litequeue worker examples.tasks --concurrency 4
Terminal 2:  python examples/enqueue_demo.py
"""

import random
import time

from litequeue import TaskQueue

queue = TaskQueue("queue.db", backoff_base=1.5)


@queue.task(max_retries=3)
def send_welcome_email(email: str, name: str) -> str:
    time.sleep(0.2)  # pretend to call an email API
    return f"welcome email sent to {email}"


@queue.task(max_retries=5)
def charge_subscription(customer_id: str, amount_kobo: int) -> dict:
    if random.random() < 0.3:  # flaky payment gateway
        raise ConnectionError("payment gateway timeout")
    return {"customer_id": customer_id, "amount_kobo": amount_kobo, "status": "charged"}


@queue.task(max_retries=1, queue="reports")
def build_monthly_report(month: str) -> str:
    time.sleep(0.5)
    return f"reports/{month}.pdf"
