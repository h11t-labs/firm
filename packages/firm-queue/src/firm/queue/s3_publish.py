"""Publish a page of jobs with a single conditional write, including cron watermarks."""

from __future__ import annotations

import os
import random
import re
import socket
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Lock
from typing import Any
from uuid import uuid4

from .._core.clock import now_utc
from .._core.s3.objects import ObjectConflict, digest
from .._core.s3.state import PAGE_SIZE, Document, encode
from .job import Job
from .s3_groups import Groups
from .scheduler import RecurringTask

Invocation = tuple[Job, tuple[Any, ...], dict[str, Any]]


@dataclass
class _Publication:
    # Only the page CAS can make the staged arguments visible to consumers.
    uncertain: bool = False


class Publications(Groups):
    name: str
    on_error: Callable[[BaseException], None]
    _registered = False
    key: str
    _payloads: str
    _publish_lock: Lock

    def register_queue(self) -> None:
        """Register a queue once, including existing queues created before discovery."""
        if not self._registered:
            key = self.store.prefix + "queue-names/v1/" + digest(self.name.encode())
            self.store.put(key, encode({"name": self.name}))
            self._registered = True

    def queue_names(self) -> list[str]:
        """Discover named queues in this bucket and prefix, including idle ones."""
        import json

        root = self.store.prefix + "queue-names/v1/"
        names: list[str] = []
        for key in self.store.iter_keys(root):
            name = json.loads(self.store.read(key)[0])["name"]
            if not isinstance(name, str) or not name or root + digest(name.encode()) != key:
                raise ObjectConflict("invalid S3 queue registration")
            names.append(name)
        return sorted(names)

    def _prepare(
        self, when: datetime, job: Job, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> tuple[Document, bytes]:
        raise NotImplementedError

    def enqueue_many(self, calls: Sequence[Invocation]) -> list[int]:
        """Publish up to one page atomically. No transaction with external data stores."""
        return self._publish(calls, now_utc())

    def tick(self, tasks: Sequence[RecurringTask], *, now: datetime | None = None) -> int:
        """Publish at most once per queue, task key and UTC cron period."""
        instant = now or now_utc()
        if instant.tzinfo is not None:
            instant = instant.astimezone(UTC).replace(tzinfo=None)
        count = 0
        for task in tasks:
            if not task.key:
                raise ValueError("empty recurring task key")
            period = task.current_period(instant).isoformat()
            count += len(
                self._publish(
                    [(task.job, task.args, task.kwargs)], instant, (task.key, period, task.schedule)
                )
            )
        return count

    def _publish(
        self, calls: Sequence[Invocation], when: datetime, cron: tuple[str, str, str] | None = None
    ) -> list[int]:
        if not 1 <= len(calls) <= PAGE_SIZE:
            raise ValueError(f"batch must contain 1 to {PAGE_SIZE} jobs")
        with self._publish_slot():
            return self._publish_admitted(calls, when, cron)

    def _publish_admitted(
        self, calls: Sequence[Invocation], when: datetime, cron: tuple[str, str, str] | None
    ) -> list[int]:
        prepared = [self._prepare(when, *call) for call in calls]
        # Staged keys depend on the sequence. Let one local publisher reserve
        # and commit that sequence at a time, after admission and serialization.
        with self._publish_lock:
            self.register_queue()
            accepted: list[tuple[Document, bytes]] = []
            publication = _Publication()
            ids: list[int] = []
            try:
                for row, data in prepared:
                    if self._reserve(row):
                        accepted.append((row, data))
                if accepted:
                    ids = self._commit_batch(accepted, cron, publication)
                return ids
            finally:
                if not ids and not publication.uncertain:
                    self._rollback_reservations(row for row, _ in prepared)

    def _rollback_reservations(self, rows: Iterable[Document]) -> None:
        for row in rows:
            try:
                self._unreserve(row)
            except Exception as exc:
                self.on_error(exc)

    def _commit_batch(
        self,
        prepared: list[tuple[Document, bytes]],
        cron: tuple[str, str, str] | None,
        publication: _Publication,
    ) -> list[int]:
        page = self._latest(self.key)
        for attempt in range(64):
            key = self._page(self.key, page)
            doc, _ = self._read(key)
            last = doc.get("sequence", page * PAGE_SIZE)
            if last == (page + 1) * PAGE_SIZE:
                page += 1
                continue
            # A predecessor cannot accept new jobs once sealed. Carry forward
            # only the last period per task, even if all its jobs are gone.
            watermarks = doc.get("recurring", {})
            if page and not doc:
                watermarks = self._read(self._page(self.key, page - 1))[0].get("recurring", {})
            if cron:
                task, period, schedule = cron
                if watermarks.get(task, {}).get("period", "") >= period:
                    return []
                watermarks = {**watermarks, task: {"period": period, "schedule": schedule}}
                if len(encode(watermarks)) > 65536:
                    raise ValueError("recurring task metadata exceeds 64 KiB")
            if last + len(prepared) > (page + 1) * PAGE_SIZE:

                def seal(
                    current: Document, end: int = (page + 1) * PAGE_SIZE, expected: int = last
                ) -> tuple[bool, None]:
                    if current.get("sequence") == expected:
                        current["sequence"] = end
                        return True, None
                    return False, None

                self._change(key, seal)
                continue
            rows = {}
            ids = list(range(last + 1, last + len(prepared) + 1))
            for ident, (metadata, arguments) in zip(ids, prepared, strict=True):
                uid = f"{ident:022d}-{uuid4().hex}"
                self.store.put(self._payloads + uid, arguments)
                rows[str(ident)] = {**metadata, "payload": uid}

            def commit(
                current: Document,
                expected: int = last,
                start: int = page * PAGE_SIZE,
                additions: Document = rows,
                marks: Document = watermarks,
            ) -> tuple[bool, bool]:
                if current.get("sequence", start) != expected:
                    return False, False
                current["sequence"] = expected + len(additions)
                current.setdefault("jobs", {}).update(additions)
                if marks:
                    current["recurring"] = marks
                return True, True

            publication.uncertain = True
            if self._change(key, commit):
                return ids
            publication.uncertain = False
            # Only a definitive loss of this sequence permits immediate cleanup.
            self.store.delete_keys(self._payloads + row["payload"] for row in rows.values())
            # Another instance advanced the tail. Desynchronise before staging again.
            time.sleep(random.uniform(0, min(0.002 * 2**attempt, 0.25)))
            page = self._latest(self.key)
        raise ObjectConflict("S3 queue remained busy during publish")

    def sweep_arguments(self, *, dry_run: bool = True) -> int:
        """Only collect immutable slots already passed by the publication cursor."""
        removed = 0
        victims = []
        page = -1
        doc: Document = {}
        for key in self.store.iter_keys(self._payloads):
            uid = key.removeprefix(self._payloads)
            if not re.fullmatch("[0-9]{22}-[a-f0-9]{32}", uid):
                continue
            ident = int(uid[:22])
            if not ident:
                continue
            number = (ident - 1) // PAGE_SIZE
            if number != page:
                page = number
                doc = self._read(self._page(self.key, page))[0]
            if (
                doc.get("sequence", 0) >= ident
                and doc.get("jobs", {}).get(str(ident), {}).get("payload") != uid
            ):
                removed += 1
                if not dry_run:
                    victims.append(key)
                    if len(victims) == 1000:
                        self.store.delete_keys(victims)
                        victims.clear()
        if not dry_run:
            self.store.delete_keys(victims)
        return removed

    def _retire_if_empty(self, doc: Document, field: str) -> None:
        if not doc.get("recurring"):
            super()._retire_if_empty(doc, field)

    def _control_key(self) -> str:
        return self.store.prefix + "controls/v1/" + digest(self.key.encode())

    def paused(self) -> bool:
        return bool(self._read(self._control_key())[0].get("paused"))

    def set_paused(self, paused: bool) -> None:
        def update(doc: Document) -> tuple[bool, None]:
            doc["paused"] = paused
            return True, None

        self._change(self._control_key(), update)

    def recurring(self) -> Document:
        return self._read(self._page(self.key, self._latest(self.key)))[0].get("recurring", {})

    def _workers_key(self) -> str:
        return self.store.prefix + "workers/v1/" + digest(self.key.encode())

    @staticmethod
    def _active(doc: Document) -> Document:
        cutoff = now_utc() - timedelta(seconds=90)
        return {
            k: v
            for k, v in doc.get("workers", {}).items()
            if datetime.fromisoformat(v["heartbeat"]) > cutoff
        }

    def update_worker(
        self, ident: str, threads: int | None, *, shard: int = 0, shards: int = 1
    ) -> None:
        """Advisory process presence only. Job ownership is fenced independently."""

        def edit(doc: Document) -> tuple[bool, None]:
            active = self._active(doc)
            if threads is None:
                active.pop(ident, None)
            else:
                now = now_utc().isoformat()
                active[ident] = {
                    "threads": threads,
                    "heartbeat": now,
                    "started": active.get(ident, {}).get("started", now),
                    "pid": os.getpid(),
                    "host": socket.gethostname(),
                }
                if shards > 1:
                    active[ident]["affinity"] = f"{shard}/{shards}"
            doc["workers"] = active
            return True, None

        self._change(self._workers_key(), edit)

    def workers(self) -> Document:
        return self._active(self._read(self._workers_key())[0])
