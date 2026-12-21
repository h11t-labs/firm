"""Small S3 queues with atomic claims, scheduled retries and fenced completion."""

from __future__ import annotations

import asyncio
import inspect
import math
import re
import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import chain
from typing import Any
from uuid import uuid4

from .._core.clock import now_utc
from .._core.poller import InterruptiblePoller, default_on_error
from .._core.s3.objects import MAX_OBJECT_BYTES, ObjectConflict, digest
from .._core.s3.state import PAGE_SIZE, Document, Paged, encode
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
    deadline: datetime


class S3Queue(Paged):
    """Paged job metadata with independent argument objects. Tasks must tolerate redelivery."""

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
        self._candidates: dict[str, tuple[str | None, tuple[int, int] | None, datetime | None]] = {}
        self.name = name
        self.key = self.root + digest(name.encode())
        self.on_error = on_error
        self._payloads = self.store.prefix + "arguments/v1/" + digest(name.encode()) + "/"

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
        arguments = serialize(args, kwargs).encode()
        uid = uuid4().hex
        row = {
            "name": job.class_name,
            "payload": uid,
            "priority": job.priority,
            "due": when.isoformat(),
            "owner": None,
            "attempt": 0,
            "failed": False,
        }
        if len(encode(row)) + 256 > MAX_OBJECT_BYTES // PAGE_SIZE:
            raise ValueError("S3 queue metadata page would be full")
        self.store.put(self._payloads + uid, arguments)

        def append(doc: Document, ident: int) -> bool:
            doc.setdefault("jobs", {})[str(ident)] = row
            return True

        return self._append(self.key, append)

    def _job_page(self, ident: int) -> str:
        if ident <= 0:
            raise ValueError("invalid job id")
        return self._page(self.key, (ident - 1) // PAGE_SIZE)

    def claim(self) -> Claim | None:
        # A stale candidate never authorizes a claim. Recheck under the page CAS.
        for _ in range(32):
            now = now_utc()
            best = None
            candidates = {}
            for key, tag in self._pages(self.key):
                cached = self._candidates.get(key)
                if cached and tag and cached[0] == tag and (cached[2] is None or cached[2] > now):
                    candidates[key] = cached
                else:
                    page, current = self._read(key)
                    ready = []
                    future = []
                    for ident, row in page.get("jobs", {}).items():
                        if row["failed"]:
                            continue
                        due = datetime.fromisoformat(row["due"])
                        if due > now:
                            future.append(due)
                        else:
                            ready.append((row["priority"], int(ident)))
                    candidates[key] = (current, min(ready, default=None), min(future, default=None))
                candidate = candidates[key][1]
                if candidate is not None and (best is None or candidate < best):
                    best = candidate
            self._candidates = candidates
            if best is None:
                return None
            _, ident = best
            result = self._take(ident)
            if result is not None:
                return result
        raise ObjectConflict("S3 queue remained busy")

    def _take(self, ident: int) -> Claim | None:
        def take(doc: Document) -> tuple[bool, tuple[str, Document] | None]:
            now = now_utc()
            row = doc.get("jobs", {}).get(str(ident))
            if not row or row["failed"] or datetime.fromisoformat(row["due"]) > now:
                return False, None
            token = uuid4().hex
            row.update(owner=token, due=(now + self.lease).isoformat())
            return True, (token, row)

        saved = self._change(self._job_page(ident), take)
        if saved is None:
            return None
        token, row = saved
        deadline = datetime.fromisoformat(row["due"])
        if now_utc() >= deadline:
            raise ObjectConflict("S3 job lease expired during claim")
        try:
            arguments = self.store.read(self._payload_key(row["payload"]))[0].decode()
        except (FileNotFoundError, ValueError) as exc:
            self.fail(Claim(ident, token, row["name"], "", row["attempt"] + 1, deadline))
            self.on_error(exc)
            return None
        if now_utc() >= deadline:
            raise ObjectConflict("S3 job lease expired during argument read")
        return Claim(ident, token, row["name"], arguments, row["attempt"] + 1, deadline)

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

        self._change(self._job_page(claim.id), extend)

    def acknowledge(self, claim: Claim) -> None:
        def finish(doc: Document) -> tuple[bool, str]:
            row = self._owned(doc, claim)
            del doc["jobs"][str(claim.id)]
            self._retire_if_empty(doc, "jobs")
            return True, row["payload"]

        self._cleanup(self._change(self._job_page(claim.id), finish))

    def _payload_key(self, uid: str) -> str:
        if not re.fullmatch("[a-f0-9]{32}", uid):
            raise ValueError("invalid S3 argument key")
        return self._payloads + uid

    def _cleanup(self, uid: str) -> None:
        try:
            self.store.delete_keys([self._payload_key(uid)])
        except Exception as exc:
            # Completion is already durable. Never redeliver for cleanup failure.
            self.on_error(exc)

    def fail(self, claim: Claim, *, retry_after: float | None = None) -> None:
        """Keep exhausted jobs for manual retry or discard."""

        def reject(doc: Document) -> tuple[bool, None]:
            row = self._owned(doc, claim)
            row.update(owner=None, attempt=row["attempt"] + 1, failed=retry_after is None)
            if retry_after is not None:
                row["due"] = (now_utc() + timedelta(seconds=retry_after)).isoformat()
            return True, None

        self._change(self._job_page(claim.id), reject)

    @staticmethod
    def _state(row: Document, now: datetime) -> str:
        if row["failed"]:
            return "failed"
        if datetime.fromisoformat(row["due"]) > now:
            return "claimed" if row["owner"] else "scheduled"
        return "ready"

    def summary(self) -> dict[str, int]:
        """One metadata scan, with no argument or result values in the response."""
        now = now_utc()
        counts = dict.fromkeys(("ready", "scheduled", "claimed", "failed"), 0)
        pages = self.store.iter_objects(self._prefix(self.key), skip_empty=True)
        for key, _ in chain(pages, [(self.key, None)]):
            for row in self._read(key)[0].get("jobs", {}).values():
                counts[self._state(row, now)] += 1
        return counts

    def inspect_page(self, cursor: str = "", limit: int = 25) -> Document:
        """Newest first. Never fetch job arguments or return ownership tokens."""
        if (cursor and not re.fullmatch("[1-9][0-9]{0,21}", cursor)) or not 1 <= limit <= 100:
            raise ValueError("invalid cursor or page size")
        before = int(cursor) if cursor else None
        rows = []
        now = now_utc()
        prefix = self._prefix(self.key)
        after = self._page(self.key, (before - 1) // PAGE_SIZE + 1) if before else ""
        pages = self.store.iter_objects(prefix, after=after, skip_empty=True)
        for key, _ in chain(pages, [(self.key, None)]):
            jobs = self._read(key)[0].get("jobs", {})
            for ident in sorted(jobs, key=int, reverse=True):
                if before and int(ident) >= before:
                    continue
                if len(rows) == limit:
                    return {"rows": rows, "next": str(rows[-1]["id"])}
                row = jobs[ident]
                state = self._state(row, now)
                rows.append(
                    {
                        "id": int(ident),
                        "job": row["name"],
                        "state": state,
                        "priority": row["priority"],
                        "attempts": row["attempt"],
                        "due": row["due"],
                    }
                )
        return {"rows": rows, "next": ""}

    def failed(self) -> dict[int, str]:
        return {
            int(i): row["name"]
            for key, _ in self._pages(self.key)
            for i, row in self._read(key)[0].get("jobs", {}).items()
            if row["failed"]
        }

    def _resolve(self, ident: int, retry: bool) -> bool:
        def resolve(doc: Document) -> tuple[bool, str | None]:
            row = doc.get("jobs", {}).get(str(ident))
            if not row or not row["failed"]:
                return False, None
            if retry:
                row.update(due=now_utc().isoformat(), failed=False, attempt=0)
            else:
                del doc["jobs"][str(ident)]
                self._retire_if_empty(doc, "jobs")
            return True, row["payload"]

        payload = self._change(self._job_page(ident), resolve)
        if payload and not retry:
            self._cleanup(payload)
        return payload is not None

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
            if now_utc() >= claim.deadline:
                raise ObjectConflict("S3 job lease expired before execution")
            result = job.perform(*args, **kwargs)
            if inspect.isawaitable(result):

                async def complete() -> None:
                    await result

                asyncio.run(complete())
        finally:
            done.set()
            thread.join()

    def run_once(self) -> bool:
        """Execute at most one registered job. Lease expiry allows redelivery."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise RuntimeError("run the S3 worker outside the event loop, e.g. asyncio.to_thread")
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
