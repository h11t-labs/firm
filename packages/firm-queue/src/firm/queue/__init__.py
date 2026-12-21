"""firm-queue — database-backed background jobs for Python.

import firm.queue as bq

bq.configure(database_url="sqlite:///queue.db")

@bq.job(queue="default")
def my_job(x): ...

my_job.enqueue(1)
"""

from __future__ import annotations

from .config import configure, current_runtime
from .job import Job, job
from .s3 import S3Queue
from .s3_runtime import S3Worker, use_s3

__version__ = "1.2.0"

__all__ = [
    "Job",
    "S3Queue",
    "S3Worker",
    "__version__",
    "configure",
    "current_runtime",
    "job",
    "use_s3",
]
