"""Small S3 queues with atomic claims, scheduled retries and fenced completion."""

from __future__ import annotations

import asyncio
import math
import re
import threading
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from itertools import chain
from typing import Any
from uuid import uuid4

from .._core.clock import now_utc
from .._core.s3.objects import MAX_OBJECT_BYTES, DeleteRejected, ObjectConflict, digest
from .._core.s3.state import PAGE_SIZE, Document, encode
from .concurrency import ConcurrencySpec
from .hooks import HOOKS
from .job import Job, perform_sync
from .registry import REGISTRY
from .s3_groups import AdmissionView
from .s3_publish import Publications
from .s3_runtime import S3Worker, claim_next, handler_scope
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
    group: str = ""
    limit: int = 1
    duration: float | None = None


class S3Queue(Publications):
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
        diagnostics: bool = False,
        keep_results: bool = False,
        preserve_finished_jobs: bool = False,
        max_publishers: int | None = None,
        on_error: Callable[[BaseException], None] | None = None,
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
            max_publishers=max_publishers,
            region=region,
            endpoint_url=endpoint_url,
        )
        self._candidates: dict[str, tuple[str | None, tuple[int, int] | None, datetime | None]] = {}
        self._bounds: dict[str, Any] | None = None
        self._publish_lock = threading.Lock()
        # Error hooks for malformed jobs may synchronously poll this queue again.
        self._claim_lock = threading.RLock()
        self.diagnostics = diagnostics
        self.keep_results = keep_results
        self.preserve_finished_jobs = preserve_finished_jobs
        self.name = name
        self.key = self.root + digest(name.encode())
        self.on_error = on_error if on_error is not None else HOOKS.fire_error
        self._payloads = self.store.prefix + "arguments/v1/" + digest(name.encode()) + "/"

    def enqueue(self, job: Job, /, *args: Any, **kwargs: Any) -> int | None:
        return self.enqueue_at(now_utc(), job, *args, **kwargs)

    def enqueue_in(self, delay: timedelta, job: Job, /, *args: Any, **kwargs: Any) -> int | None:
        return self.enqueue_at(now_utc() + delay, job, *args, **kwargs)

    def enqueue_at(self, when: datetime, job: Job, /, *args: Any, **kwargs: Any) -> int | None:
        ids = self._publish([(job, args, kwargs)], when)
        return ids[0] if ids else None

    def _prepare(
        self, when: datetime, job: Job, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> tuple[Document, bytes]:
        if job.queue_name != self.name:
            raise ValueError("job belongs to a different queue")

        if when.tzinfo is not None:
            when = when.astimezone(UTC).replace(tzinfo=None)
        arguments = serialize(args, kwargs).encode()
        row: Document = {
            "name": job.class_name,
            "priority": job.priority,
            "created": now_utc().isoformat(),
            "due": when.isoformat(),
            "owner": None,
            "attempt": 0,
            "failed": False,
        }
        spec = job.concurrency
        if spec is not None:
            if (
                not isinstance(spec, ConcurrencySpec)
                or spec.limit < 1
                or not math.isfinite(spec.duration)
                or spec.duration < 0.001
            ):
                raise ValueError("invalid concurrency group")
            row.update(
                group=digest(spec.key_for(args, kwargs).encode()),
                limit=spec.limit,
                duration=spec.duration,
                conflict=spec.on_conflict,
            )
        if len(arguments) > MAX_OBJECT_BYTES or len(encode(row)) + 512 > MAX_OBJECT_BYTES // (
            2 * PAGE_SIZE
        ):
            raise ValueError("S3 queue metadata page would be full")
        return row, arguments

    def _job_page(self, ident: int) -> str:
        if ident <= 0:
            raise ValueError("invalid job id")
        return self._page(self.key, (ident - 1) // PAGE_SIZE)

    @property
    def _index_key(self) -> str:
        return self.store.prefix + "claim-index/v1/" + digest(self.name.encode())

    def refresh_claim_index(self) -> int:
        """Snapshot priority floors for cold readers. Page zero has no LIST tag."""

        def publish(doc: Document) -> tuple[bool, Document]:
            previous = doc.get("bounds")
            bounds = self._priority_bounds(previous if isinstance(previous, dict) else {})
            doc["bounds"] = bounds
            return previous != bounds, bounds

        bounds = self._change(self._index_key, publish)
        self._bounds = bounds
        return len(bounds)

    def _priority_bounds(self, previous: Document) -> Document:
        bounds: Document = {}
        for key, listed_tag in self._pages(self.key)[1:]:
            number = str(self._number(key))
            hint = previous.get(number)
            if (
                listed_tag
                and isinstance(hint, list)
                and len(hint) == 2
                and hint[0] == listed_tag
                and (hint[1] is None or type(hint[1]) is int)
            ):
                bounds[number] = hint
            else:
                page, tag = self._read(key)
                # Include leased and scheduled jobs so time alone cannot lower this floor.
                priorities = (
                    row["priority"]
                    for row in page.get("jobs", {}).values()
                    if not row["failed"] and "result" not in row
                )
                bounds[number] = [tag, min(priorities, default=None)]
            if len(bounds) == 65536:
                break
        return bounds

    def _load_bounds(self) -> Document:
        try:
            bounds = self._read(self._index_key)[0].get("bounds")
        except (ValueError, ObjectConflict):
            return {}
        return bounds if isinstance(bounds, dict) else {}

    def claim(self, *, shard: int = 0, shards: int = 1) -> Claim | None:
        """Prefer local pages within a priority, then steal work from other lanes."""
        return self._next_claim(shard, shards, None)

    def _next_claim(
        self, shard: int, shards: int, stopping: Callable[[], bool] | None
    ) -> Claim | None:
        if type(shard) is not int or type(shards) is not int or not 0 <= shard < shards:
            raise ValueError("expected 0 <= shard < shards")
        # Protect the shared candidate cache and avoid duplicate scans of the same head.
        with self._claim_lock:
            return self._claim(shard, shards, stopping)

    def _claim(self, shard: int, shards: int, stopping: Callable[[], bool] | None) -> Claim | None:
        def select_candidate() -> tuple[S3Queue, int] | None:
            now = now_utc()
            view = AdmissionView(self, now, claiming=True)
            best = None
            candidates = {}
            pages = self._pages(self.key)
            if len(pages) >= 5 and self._bounds is None:
                self._bounds = self._load_bounds()
            if shards > 1:
                pages.sort(key=lambda pair: self._number(pair[0]) % shards != shard)
            for key, tag in pages:
                # Stable page order settles ties, including when a floor skips a GET.
                if tag and self._bounds:
                    hint = self._bounds.get(str(self._number(key)))
                    if isinstance(hint, list) and len(hint) == 2 and hint[0] == tag:
                        floor = hint[1]
                        if floor is None or (
                            type(floor) is int and best is not None and best[0] <= floor
                        ):
                            continue
                cached = self._candidates.get(key)
                if (
                    not blocked
                    and cached
                    and tag
                    and cached[0] == tag
                    and (cached[2] is None or cached[2] > now)
                ):
                    candidates[key] = cached
                else:
                    page, current = self._read(key)
                    ready = []
                    future = []
                    for ident, row in page.get("jobs", {}).items():
                        if row["failed"] or "result" in row or (ident in blocked):
                            continue
                        due = datetime.fromisoformat(row["due"])
                        if due > now:
                            future.append(due)
                        else:
                            ready.append((row["priority"], int(ident)))
                    # Resolve permits in priority order, only until a page can
                    # improve the current winner. Group state can change without
                    # a new page ETag, so never reuse a permit-dependent result.
                    winner = None
                    for priority, job_id in sorted(ready):
                        row = page["jobs"][str(job_id)]
                        if row.get("group") and row["conflict"] == "block":
                            future.append(now)
                            if best is not None and best[0] <= priority:
                                break
                            if not view.eligible(row):
                                continue
                        winner = (priority, job_id)
                        break
                    candidates[key] = (current, winner, min(future, default=None))
                candidate = candidates[key][1]
                if candidate is not None and (best is None or candidate[0] < best[0]):
                    best = candidate
            if not blocked:
                self._candidates = candidates
            if best is None or self.paused():
                return None
            return self, best[1]

        blocked: set[str] = set()
        result = claim_next(select_candidate, stopping, {self: blocked})
        return result[1] if result else None

    def _take(self, ident: int, blocked: set[str]) -> tuple[Claim | None, bool]:
        """Return the claim and whether another writer won this candidate."""

        def take(doc: Document) -> tuple[bool, tuple[str, Document] | None]:
            now = now_utc()
            row = doc.get("jobs", {}).get(str(ident))
            if (
                not row
                or row["failed"]
                or "result" in row
                or datetime.fromisoformat(row["due"]) > now
            ):
                return False, None
            token = uuid4().hex
            lease = (
                min(self.lease, timedelta(seconds=row["duration"]))
                if "duration" in row
                else self.lease
            )
            # Discard applies only at first admission. An expired lease must
            # remain recoverable even if a waiter took the released group slot.
            if row.get("group") and (row["owner"] or row["attempt"] or row.get("reservation")):
                row["conflict"] = "block"
            row.update(owner=token, due=(now + lease).isoformat())
            return True, (token, row)

        saved = self._change(self._job_page(ident), take)
        if saved is None:
            return None, True
        token, row = saved
        deadline = datetime.fromisoformat(row["due"])
        if now_utc() >= deadline:
            raise ObjectConflict("S3 job lease expired during claim")
        claim = Claim(
            ident,
            token,
            row["name"],
            "",
            row["attempt"] + 1,
            deadline,
            row.get("group", ""),
            row.get("limit", 1),
            row.get("duration"),
        )
        if not self._permit(
            claim.group, token, claim.limit, deadline, reservation=row.get("reservation", "")
        ):
            if row["conflict"] == "discard":
                self._discard_claim(claim)
            else:
                blocked.add(str(ident))

                def unblock(doc: Document) -> tuple[bool, None]:
                    self._owned(doc, claim).update(owner=None, due=now_utc().isoformat())
                    return True, None

                self._change(self._job_page(ident), unblock)
            return None, False
        try:
            arguments = self.store.read(self._payload_key(row["payload"]))[0].decode()
        except (FileNotFoundError, ValueError) as exc:
            self.fail(claim)
            self.on_error(exc)
            return None, False
        if now_utc() >= deadline:
            raise ObjectConflict("S3 job lease expired during argument read")
        return replace(claim, arguments=arguments), False

    def _owned(self, doc: Document, claim: Claim) -> Document:
        row = doc.get("jobs", {}).get(str(claim.id))
        if (
            not row
            or row["owner"] != claim.token
            or datetime.fromisoformat(row["due"]) <= now_utc()
        ):
            raise ObjectConflict("S3 job lease lost")
        return row

    def _interval(self, claim: Claim) -> float:
        return min(self.lease.total_seconds(), claim.duration or math.inf)

    def renew(self, claim: Claim) -> None:
        deadline = now_utc() + timedelta(seconds=self._interval(claim))
        self._permit(claim.group, claim.token, claim.limit, deadline, renew=True)

        def extend(doc: Document) -> tuple[bool, None]:
            self._owned(doc, claim)["due"] = deadline.isoformat()
            return True, None

        self._change(self._job_page(claim.id), extend)

    def _release(self, claim: Claim) -> None:
        try:
            self._permit(claim.group, claim.token, claim.limit, None)
        except Exception as exc:
            self.on_error(exc)

    def acknowledge(self, claim: Claim, result: Any = None) -> None:
        if self.keep_results:
            self._complete(claim, self._encode_result(result))
        elif self.preserve_finished_jobs:
            # Keep the existing result marker readable by older workers, without storing output.
            self._complete(claim, self._encode_result(None))
        else:
            self._discard_claim(claim)

    def _encode_result(self, result: Any) -> str:
        encoded = serialize((result,), {})
        if len(encode(encoded)) > 32768:
            raise ValueError("S3 job result exceeds 32 KiB")
        return encoded

    def _complete(self, claim: Claim, encoded: str) -> None:
        def finish(doc: Document) -> tuple[bool, str]:
            row = self._owned(doc, claim)
            row.update(
                result=encoded, owner=None, due=now_utc().isoformat(), attempt=row["attempt"] + 1
            )
            return True, row.pop("payload")

        uid = self._change(self._job_page(claim.id), finish)
        self._release(claim)
        self._cleanup(uid)

    def result(self, ident: int) -> Any:
        row = self._read(self._job_page(ident))[0].get("jobs", {}).get(str(ident), {})
        if "result" not in row:
            raise KeyError(ident)
        return deserialize(row["result"])[0][0]

    def forget(self, ident: int) -> bool:
        return self.discard_job(ident, state="finished")

    def _discard_claim(self, claim: Claim) -> None:
        def finish(doc: Document) -> tuple[bool, str]:
            row = self._owned(doc, claim)
            del doc["jobs"][str(claim.id)]
            self._retire_if_empty(doc, "jobs")
            return True, row["payload"]

        uid = self._change(self._job_page(claim.id), finish)
        self._release(claim)
        self._cleanup(uid)

    def _payload_key(self, uid: str) -> str:
        if not re.fullmatch("(?:[0-9]{22}-)?[a-f0-9]{32}", uid):
            raise ValueError("invalid S3 argument key")
        return self._payloads + uid

    def _cleanup(self, uid: str) -> None:
        try:
            # This UUID belongs to a completed job and cannot be reused.
            # Never repeat a handler, a mutable-key delete or a whole batch.
            key = self._payload_key(uid)
            for attempt in range(6):
                try:
                    self.store.delete_keys([key])
                    return
                except DeleteRejected as exc:
                    error = exc.errors[0]
                    if (
                        attempt == 5
                        or len(exc.errors) != 1
                        or error.get("Key") != key
                        or error.get("Code") not in {"SlowDown", "SlowDownWrite"}
                    ):
                        raise
                    time.sleep(0.1 * 2**attempt)
        except Exception as exc:
            # Completion is already durable. Never redeliver for cleanup failure.
            self.on_error(exc)

    def fail(
        self, claim: Claim, *, retry_after: float | None = None, error: BaseException | None = None
    ) -> None:
        """Keep exhausted jobs for manual retry or discard."""

        def reject(doc: Document) -> tuple[bool, None]:
            row = self._owned(doc, claim)
            row.update(owner=None, attempt=row["attempt"] + 1, failed=retry_after is None)
            if error is not None:
                row["error_type"] = type(error).__name__[:128]
                if self.diagnostics:
                    try:
                        row["error_message"] = str(error)[:1024]
                    except Exception:
                        row["error_message"] = "<unprintable>"
            if retry_after is not None:
                row["due"] = (now_utc() + timedelta(seconds=retry_after)).isoformat()
            return True, None

        self._change(self._job_page(claim.id), reject)
        self._release(claim)

    states = ("ready", "scheduled", "claimed", "failed", "finished", "blocked")

    def _state(self, row: Document, now: datetime, view: AdmissionView | None = None) -> str:
        if "result" in row:
            return "finished"
        if row["failed"]:
            return "failed"
        if datetime.fromisoformat(row["due"]) > now:
            return "claimed" if row["owner"] else "scheduled"
        if (
            row.get("group")
            and row["conflict"] == "block"
            and not (view or AdmissionView(self, now)).eligible(row)
        ):
            return "blocked"
        return "ready"

    def latest_page_status(self) -> dict[str, int | bool]:
        """Check the newest metadata page and pause flag without scanning older pages."""
        number = self._latest(self.key)
        page, tag = self._read(self._page(self.key, number))
        if number and not tag:
            raise ObjectConflict("missing S3 queue page")
        rows = page.get("jobs", {})
        return {
            "paused": self.paused(),
            "failed": sum(bool(row["failed"]) for row in rows.values()),
            "jobs": len(rows),
            "partial": number > 0,
        }

    def summary(self) -> dict[str, int | float]:
        """One metadata scan, with no argument or result values in the response."""
        return self.overview(0)["summary"]

    def overview(self, limit: int = 25) -> Document:
        """Group job classes and failures during an explicit totals scan."""
        if not 0 <= limit <= 100:
            raise ValueError("invalid overview limit")
        classes: Counter[str] = Counter()
        exceptions: Counter[str] = Counter()
        now = now_utc()
        view = AdmissionView(self, now)
        oldest = now
        counts = dict.fromkeys(self.states, 0)
        pages = self.store.iter_objects(self._prefix(self.key), skip_empty=True)
        for key, _ in chain(pages, [(self.key, None)]):
            for row in self._read(key)[0].get("jobs", {}).values():
                state = self._state(row, now, view)
                counts[state] += 1
                if limit:
                    classes[row["name"]] += 1
                    if state == "failed":
                        exceptions[row.get("error_type", "Unknown")] += 1
                if state == "ready":
                    oldest = min(oldest, datetime.fromisoformat(row["due"]))
        return {
            "summary": {**counts, "latency_seconds": (now - oldest).total_seconds()},
            "top": [{"job": name, "jobs": count} for name, count in classes.most_common(limit)],
            "exceptions": [
                {"exception": name, "failed": count}
                for name, count in exceptions.most_common(limit)
            ],
        }

    def size(self) -> int:
        return int(self.summary()["ready"])

    def latency(self) -> float:
        return self.summary()["latency_seconds"]

    def clear(self) -> int:
        """Remove ready jobs only. A concurrent claim invalidates the page CAS."""
        cutoff = now_utc()

        # Expired reservations are reconciled against published pages. Freeze
        # the selection before deleting any page, then recheck under each CAS.
        view = AdmissionView(self, cutoff)
        selected: dict[str, set[str]] = {}
        for key, _ in self._pages(self.key):
            jobs = self._read(key)[0].get("jobs", {})
            ids = {
                k
                for k, row in jobs.items()
                if not row["owner"] and self._state(row, cutoff, view) == "ready"
            }
            if ids:
                selected[key] = ids

        removed = 0
        for key, ids in selected.items():

            def remove(
                doc: Document, candidates: set[str] = ids, page: str = key
            ) -> tuple[bool, list[Document]]:
                jobs = doc.get("jobs", {})
                current = view.recheck(page, doc)
                victims = [
                    k
                    for k, row in jobs.items()
                    if k in candidates
                    and not row["owner"]
                    and self._state(row, cutoff, current) == "ready"
                ]
                payloads = [jobs.pop(k) for k in victims]
                if victims:
                    self._retire_if_empty(doc, "jobs")
                return bool(victims), payloads

            victims = self._change(key, remove)
            self._rollback_reservations(victims)
            for row in victims:
                self._cleanup(row["payload"])
                removed += 1
        return removed

    def clear_finished(self, older_than: timedelta | None = None, batch_size: int = 500) -> int:
        """Remove at most one batch of retained results, rechecking each page on conflict."""
        if batch_size < 1 or (older_than is not None and older_than < timedelta(0)):
            raise ValueError("positive batch size and nonnegative retention required")
        cutoff = now_utc() - older_than if older_than is not None else None
        removed = 0

        def prune(doc: Document) -> tuple[bool, int]:
            jobs = doc.get("jobs", {})
            victims = [
                k
                for k, row in jobs.items()
                if "result" in row
                and (cutoff is None or datetime.fromisoformat(row["due"]) < cutoff)
            ][: batch_size - removed]
            for k in victims:
                del jobs[k]
            if victims:
                self._retire_if_empty(doc, "jobs")
            return bool(victims), len(victims)

        for key, _ in self._pages(self.key):
            removed += self._change(key, prune)
            if removed == batch_size:
                break
        return removed

    def discard_job(self, ident: int, *, state: str = "") -> bool:
        """Remove an unowned job only if it still matches the requested state."""
        if state and state not in self.states:
            raise ValueError("invalid job state")

        def remove(doc: Document) -> tuple[bool, Document | None]:
            jobs = doc.get("jobs", {})
            row = jobs.get(str(ident))
            if not row or row["owner"] or (state and self._state(row, now_utc()) != state):
                return False, None
            del jobs[str(ident)]
            self._retire_if_empty(doc, "jobs")
            return True, row

        removed = self._change(self._job_page(ident), remove)
        if removed is None:
            return False
        self._unreserve(removed)
        if "payload" in removed:
            self._cleanup(removed["payload"])
        return True

    def _next_rank(
        self, shard: int, shards: int, blocked: set[str] | None = None
    ) -> tuple[int, bool, str, int] | None:
        """Rank eligible work across queues without claiming losing candidates."""
        if self.paused():
            return None
        now = now_utc()
        view = AdmissionView(self, now, claiming=True)
        best = None
        pages = self._pages(self.key)
        if len(pages) >= 5 and self._bounds is None:
            self._bounds = self._load_bounds()
        for key, tag in pages:
            page = self._number(key)
            hint = (self._bounds or {}).get(str(page))
            if tag and isinstance(hint, list) and len(hint) == 2 and hint[0] == tag:
                floor = hint[1]
                if floor is None or (type(floor) is int and best and floor > best[0]):
                    continue
            for ident, row in self._read(key)[0].get("jobs", {}).items():
                if blocked and ident in blocked:
                    continue
                candidate = (
                    row["priority"],
                    page % shards != shard,
                    row.get("created", row["due"]),
                    int(ident),
                )
                if (best is None or candidate < best) and self._state(row, now, view) == "ready":
                    best = candidate
        return best

    def job_detail(self, ident: int) -> Document | None:
        """Read one job directly with optional diagnostics and without exposing leases."""
        row = self._read(self._job_page(ident))[0].get("jobs", {}).get(str(ident))
        if not row:
            return None
        detail = self._metadata(ident, row, self._state(row, now_utc()))
        if self.diagnostics:
            if "payload" in row:
                try:
                    raw, _ = self.store.read(self._payload_key(row["payload"]))
                except FileNotFoundError:
                    # A concurrent acknowledgement may already have removed it.
                    detail["arguments"] = "(unavailable)"
                else:
                    detail["arguments"] = raw.decode()[:4096]
            if "result" in row:
                detail["result"] = row["result"][:4096]
            if "error_message" in row:
                detail["error_message"] = row["error_message"]
        return detail

    @staticmethod
    def _metadata(ident: int, row: Document, state: str) -> Document:
        return {
            "id": ident,
            "job": row["name"],
            "state": state,
            "priority": row["priority"],
            "attempts": row["attempt"],
            "last_error": row.get("error_type", ""),
            "due": row["due"],
            "created": row.get("created", ""),
        }

    def inspect_page(
        self,
        cursor: str = "",
        limit: int = 25,
        *,
        status: str = "",
        search: str = "",
        exception: str = "",
        class_name: str = "",
    ) -> Document:
        """Newest first. Never fetch job arguments or return ownership tokens."""
        if (cursor and not re.fullmatch("[1-9][0-9]{0,21}", cursor)) or not 1 <= limit <= 100:
            raise ValueError("invalid cursor or page size")
        if status and status not in self.states:
            raise ValueError("invalid job state")
        if exception:
            if status and status != "failed":
                raise ValueError("exception requires failed jobs")
            status = "failed"
        before = int(cursor) if cursor else None
        rows = []
        now = now_utc()
        view = AdmissionView(self, now)
        prefix = self._prefix(self.key)
        after = self._page(self.key, (before - 1) // PAGE_SIZE + 1) if before else ""
        pages = self.store.iter_objects(prefix, after=after, skip_empty=True)
        for key, _ in chain(pages, [(self.key, None)]):
            jobs = self._read(key)[0].get("jobs", {})
            for ident in sorted(jobs, key=int, reverse=True):
                if before and int(ident) >= before:
                    continue
                row = jobs[ident]
                if class_name and row["name"] != class_name:
                    continue
                if exception and row.get("error_type") != exception:
                    continue
                if search and search != ident and search.casefold() not in row["name"].casefold():
                    continue
                state = self._state(row, now, view)
                if status and state != status:
                    continue
                if len(rows) == limit:
                    return {"rows": rows, "next": str(rows[-1]["id"])}
                rows.append(self._metadata(int(ident), row, state))
        return {"rows": rows, "next": ""}

    def failed(self) -> dict[int, str]:
        return {
            int(i): row["name"]
            for key, _ in self._pages(self.key)
            for i, row in self._read(key)[0].get("jobs", {}).items()
            if row["failed"]
        }

    def _retry_page(self, key: str, only: str | None = None) -> int:
        """Reserve before publishing retries. A losing CAS releases only our tokens."""
        for _ in range(32):
            doc, tag = self._read(key)
            rows = [
                row
                for ident, row in doc.get("jobs", {}).items()
                if row["failed"] and (only is None or ident == only)
            ]
            if not rows:
                return 0
            prepared: list[Document] = []
            try:
                for row in rows:
                    for field in ("error_type", "error_message", "reservation"):
                        row.pop(field, None)
                    row.update(due=now_utc().isoformat(), failed=False, attempt=0)
                    if row.get("group"):
                        # Explicit retries wait for capacity even for discard-on-enqueue jobs.
                        row["conflict"] = "block"
                        prepared.append(row)
                        self._reserve(row)
                doc["revision"] = uuid4().hex
                data = encode(doc)
            except Exception:
                self._rollback_reservations(prepared)
                raise
            # A timeout here may mean success. Expiring reservations reconcile
            # against the durable page if the caller never learns the outcome.
            if self.store.swap(key, data, etag=tag):
                return len(rows)
            saved = self.store.read_tagged(key)
            if saved and saved[0] == data:
                return len(rows)
            self._rollback_reservations(prepared)
        raise ObjectConflict("S3 retry page remained busy")

    def retry(self, ident: int) -> bool:
        return bool(self._retry_page(self._job_page(ident), str(ident)))

    def retry_all(self) -> int:
        """Re-admit failed jobs per page, leaving active leases and results alone."""
        return sum(self._retry_page(key) for key, _ in self._pages(self.key))

    def discard(self, ident: int) -> bool:
        return self.discard_job(ident, state="failed")

    def _perform(self, job: Job, claim: Claim) -> Any:
        """Keep renewing until the handler returns. A crash stops renewal."""
        done = threading.Event()

        def heartbeat() -> None:
            while not done.wait(self._interval(claim) / 3):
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
            return perform_sync(job, args, kwargs)
        finally:
            done.set()
            thread.join()

    def run_once(
        self, *, shard: int = 0, shards: int = 1, _stopping: Callable[[], bool] | None = None
    ) -> bool:
        """Execute at most one registered job. Lease expiry allows redelivery."""
        self._check_sync()
        claim = self._next_claim(shard, shards, _stopping)
        if claim is None:
            return False
        return self._execute(claim)

    @staticmethod
    def _check_sync() -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise RuntimeError("run the S3 worker outside the event loop, e.g. asyncio.to_thread")

    def _execute(self, claim: Claim) -> bool:
        job = None
        try:
            job = REGISTRY.lookup(claim.class_name)
            if job.queue_name != self.name or bool(job.concurrency) != bool(claim.group):
                raise ValueError("job no longer compatible with this S3 queue")
            with handler_scope(self):
                value = self._perform(job, claim)
            encoded = self._encode_result(value) if self.keep_results else None
        except BaseException as exc:
            delay = job.retry_policy.retry_delay(claim.attempt) if job else None
            self.fail(claim, retry_after=delay, error=exc)
            self.on_error(exc)
        else:
            if encoded is None:
                self.acknowledge(claim)
            else:
                self._complete(claim, encoded)
        return True

    def worker(
        self,
        *,
        polling_interval: float = 1.0,
        threads: int = 1,
        shard: int = 0,
        shards: int = 1,
        index_interval: float | None = None,
    ) -> S3Worker:
        """Return a stopped worker. Stop it before closing this queue."""
        return S3Worker(
            self,
            polling_interval=polling_interval,
            threads=threads,
            shard=shard,
            shards=shards,
            index_interval=index_interval,
        )

    def drain(self, limit: int = 100) -> int:
        return self.worker().drain(limit)
