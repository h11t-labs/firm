"""Small S3 queues with atomic claims, scheduled retries and fenced completion."""

from __future__ import annotations

import math
import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

from .._core.clock import now_utc
from .._core.poller import InterruptiblePoller, default_on_error
from .._core.s3.objects import MAX_OBJECT_BYTES, ObjectConflict, digest
from .._core.s3.state import Document, Documents, encode
from .job import Job
from .registry import REGISTRY
from .serialization import deserialize, serialize


@dataclass(frozen=True)
class Claim:
    """A temporary right to finish one job. Each takeover gets a distinct token."""

    id: int
    token: str
    class_name: str
    arguments: str
    attempt: int


class S3Queue(Documents):
    """One bounded document per named queue. Tasks must tolerate redelivery."""

    def __init__(
        self,
        bucket: str,
        *,
        name: str = "default",
        prefix: str = "firm-queue",
        client: Any = None,
        region: str | None = None,
        endpoint_url: str | None = None,
        lease_seconds: float = 300,
        on_error: Callable[[BaseException], None] = default_on_error,
    ) -> None:
        if not name or not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("queue name and positive lease duration required")
        self.lease = timedelta(seconds=lease_seconds)
        if not self.lease:
            raise ValueError("lease duration too short")
        super().__init__(
            bucket,
            prefix=prefix,
            kind="queues",
            client=client,
            region=region,
            endpoint_url=endpoint_url,
        )
        self.name = name
        self.key = self.root + digest(name.encode())
        self.on_error = on_error

    def enqueue(self, job: Job, /, *args: Any, **kwargs: Any) -> int:
        return self.enqueue_at(now_utc(), job, *args, **kwargs)

    def enqueue_in(self, delay: timedelta, job: Job, /, *args: Any, **kwargs: Any) -> int:
        return self.enqueue_at(now_utc() + delay, job, *args, **kwargs)

    def enqueue_at(self, when: datetime, job: Job, /, *args: Any, **kwargs: Any) -> int:
        if job.queue_name != self.name:
            raise ValueError("job belongs to a different queue")
        if job.concurrency is not None:
            raise ValueError("S3 queues do not support concurrency groups")
        if when.tzinfo is not None:
            when = when.astimezone(UTC).replace(tzinfo=None)
        arguments = serialize(args, kwargs)

        def append(doc: Document) -> tuple[bool, int]:
            ident = doc.get("sequence", 0) + 1
            doc["sequence"] = ident
            jobs = doc.setdefault("jobs", {})
            jobs[str(ident)] = {
                "name": job.class_name,
                "arguments": arguments,
                "priority": job.priority,
                "due": when.isoformat(),
                "owner": None,
                "attempt": 0,
                "failed": False,
            }
            # Reserve room for every claim token and retry counter, even at capacity.
            if len(encode(doc)) + 128 * (1 + len(jobs)) > MAX_OBJECT_BYTES:
                raise ValueError("S3 queue is full")
            return True, ident

        return self._change(self.key, append)

    def claim(self) -> Claim | None:
        def take(doc: Document) -> tuple[bool, Claim | None]:
            now = now_utc()
            jobs = doc.get("jobs", {})
            ready = (
                (row["priority"], int(key))
                for key, row in jobs.items()
                if not row["failed"] and datetime.fromisoformat(row["due"]) <= now
            )
            selected = min(ready, default=None)
            if selected is None:
                return False, None
            _, ident = selected
            row = jobs[str(ident)]
            token = uuid4().hex
            row.update(owner=token, due=(now + self.lease).isoformat())
            return True, Claim(ident, token, row["name"], row["arguments"], row["attempt"] + 1)

        return self._change(self.key, take)

    def _owned(self, doc: Document, claim: Claim) -> Document:
        row = doc.get("jobs", {}).get(str(claim.id))
        if (
            not row
            or row["owner"] != claim.token
            or datetime.fromisoformat(row["due"]) <= now_utc()
        ):
            raise ObjectConflict("S3 job lease lost")
        return row

    def renew(self, claim: Claim) -> None:
        def extend(doc: Document) -> tuple[bool, None]:
            self._owned(doc, claim)["due"] = (now_utc() + self.lease).isoformat()
            return True, None

        self._change(self.key, extend)

    def acknowledge(self, claim: Claim) -> None:
        def finish(doc: Document) -> tuple[bool, None]:
            self._owned(doc, claim)
            del doc["jobs"][str(claim.id)]
            return True, None

        self._change(self.key, finish)

    def fail(self, claim: Claim, *, retry_after: float | None = None) -> None:
        """Keep exhausted jobs for manual retry or discard."""

        def reject(doc: Document) -> tuple[bool, None]:
            row = self._owned(doc, claim)
            row.update(owner=None, attempt=row["attempt"] + 1, failed=retry_after is None)
            if retry_after is not None:
                row["due"] = (now_utc() + timedelta(seconds=retry_after)).isoformat()
            return True, None

        self._change(self.key, reject)

    def failed(self) -> dict[int, str]:
        jobs = self._read(self.key)[0].get("jobs", {})
        return {int(key): row["name"] for key, row in jobs.items() if row["failed"]}

    def _resolve(self, ident: int, retry: bool) -> bool:
        def resolve(doc: Document) -> tuple[bool, bool]:
            row = doc.get("jobs", {}).get(str(ident))
            if not row or not row["failed"]:
                return False, False
            if retry:
                row.update(due=now_utc().isoformat(), failed=False, attempt=0)
            else:
                del doc["jobs"][str(ident)]
            return True, True

        return self._change(self.key, resolve)

    def retry(self, ident: int) -> bool:
        return self._resolve(ident, True)

    def discard(self, ident: int) -> bool:
        return self._resolve(ident, False)

    def _perform(self, job: Job, claim: Claim) -> None:
        """Keep renewing until the handler returns. A crash stops renewal."""
        done = threading.Event()

        def heartbeat() -> None:
            while not done.wait(self.lease.total_seconds() / 3):
                try:
                    self.renew(claim)
                except Exception as exc:
                    self.on_error(exc)
                    return

        args, kwargs = deserialize(claim.arguments)
        thread = threading.Thread(target=heartbeat, daemon=True, name="firm-s3-renew")
        thread.start()
        try:
            job.perform(*args, **kwargs)
        finally:
            done.set()
            thread.join()

    def run_once(self) -> bool:
        """Execute at most one registered job. Lease expiry allows redelivery."""
        claim = self.claim()
        if claim is None:
            return False
        job = None
        try:
            job = REGISTRY.lookup(claim.class_name)
            if job.queue_name != self.name or job.concurrency is not None:
                raise ValueError("job no longer compatible with this S3 queue")
            self._perform(job, claim)
        except Exception as exc:
            delay = job.retry_policy.retry_delay(claim.attempt) if job else None
            self.fail(claim, retry_after=delay)
            self.on_error(exc)
        else:
            self.acknowledge(claim)
        return True

    def worker(self, *, polling_interval: float = 1.0) -> InterruptiblePoller:
        """Return a stopped worker. Stop it before closing this queue."""
        return _Worker(self, polling_interval)


class _Worker(InterruptiblePoller):
    def __init__(self, queue: S3Queue, interval: float) -> None:
        if interval <= 0:
            raise ValueError("polling interval must be positive")
        super().__init__(0, idle_interval=interval, name="firm-s3-worker", on_error=queue.on_error)
        self.queue = queue

    def poll(self) -> int:
        return int(self.queue.run_once())
