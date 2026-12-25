"""litequeue: durable background jobs with nothing but Python and SQLite."""

from .queue import Job, TaskQueue

__all__ = ["TaskQueue", "Job"]
__version__ = "1.0.0"
