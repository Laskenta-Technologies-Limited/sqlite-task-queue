import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from examples.tasks import build_monthly_report, charge_subscription, queue, send_welcome_email  # noqa: E402

for i in range(5):
    send_welcome_email.delay(f"user{i}@example.com", f"User {i}")
for i in range(5):
    charge_subscription.delay(f"CUS{i:03d}", 500_000, _priority=10)   # payments jump the line
build_monthly_report.delay("2026-12", _delay=5)                         # runs in 5 seconds

print("Enqueued 11 jobs:", queue.stats())
