"""Opt-in S3 FIFO maintenance. Each pass scans one namespace and bounds candidate memory."""

from __future__ import annotations

import heapq
import random
from collections.abc import Iterator
from datetime import datetime
from threading import Lock
from typing import TYPE_CHECKING, Any

from .._core.poller import InterruptiblePoller
from .expiry import EXPIRY_MULTIPLIER

if TYPE_CHECKING:
    from .s3 import S3Cache


class S3Expiry(InterruptiblePoller):
    def __init__(self, cache: S3Cache, interval: float, background: bool) -> None:
        super().__init__(interval, name="s3-cache-expiry", on_error=cache.on_error)
        self.cache = cache
        self.background = background
        self._pending = background
        self._lock = Lock()
        # Immutable, bounded metadata snapshots. No cache payloads are retained.
        self._metadata: dict[str, tuple[str, str, datetime, int]] = {}

    def maybe_trigger(self, writes: int = 1) -> None:
        if random.random() < writes * EXPIRY_MULTIPLIER / self.cache.expiry_batch_size:
            with self._lock:
                self._pending = True
            self.wake()

    def poll(self) -> int:
        with self._lock:
            run = self._pending or self.background
            self._pending = False
        return self.run_once() if run else 0

    def overview(self, limit: int) -> dict[str, Any]:
        if not 0 <= limit <= 100:
            raise ValueError("invalid overview limit")
        counts = {"entries": 0, "expired": 0, "estimated_bytes": 0}
        candidates = self._scan(counts, write=False)
        if limit:
            newest = heapq.nlargest(limit, candidates, key=lambda row: (row[1], row[2]))
        else:
            for _ in candidates:
                pass
            newest = []
        return {
            "summary": counts,
            "recent": [
                {
                    "key": key.removeprefix(self.cache.root),
                    "inserted": stamp.isoformat(),
                    "bytes": size,
                    "state": "live" if live else "expired",
                }
                for live, stamp, key, _, size in newest
            ],
        }

    def _scan(
        self, counts: dict[str, int], *, write: bool = True
    ) -> Iterator[tuple[bool, datetime, str, str, int]]:
        previous = self._metadata
        current = {}
        for path, listed_tag in self.cache.store.iter_objects(self.cache.root):
            entry = previous.get(path)
            if not listed_tag or not entry or entry[0] != listed_tag:
                if write:
                    doc, tag = self.cache._maintenance_entry(path)
                else:
                    doc, tag = self.cache._read_metadata(path)
                if tag is None or not doc:
                    continue
                size = int(doc.get("byte_size", len(doc["value"])))
                entry = (
                    tag,
                    doc["created"],
                    datetime.fromisoformat(doc.get("inserted", doc["created"])),
                    size,
                )
            if entry[0] and len(current) < 10000:
                current[path] = entry
            tag, created, inserted, size = entry
            live = self.cache._live({"created": created})
            counts["entries"] += 1
            counts["estimated_bytes"] += size
            counts["expired"] += int(not live)
            yield live, inserted, path, tag, size
        self._metadata = current

    def run_once(self) -> int:
        cache = self.cache
        counts = {"entries": 0, "expired": 0, "estimated_bytes": 0}
        candidates = heapq.nsmallest(cache.expiry_batch_size, self._scan(counts))
        removed = 0
        for live, _, path, tag, size in candidates:
            if (
                live
                and (cache.max_entries is None or counts["entries"] <= cache.max_entries)
                and (cache.max_size is None or counts["estimated_bytes"] <= cache.max_size)
            ):
                break
            if cache._remove(path, tag):
                removed += 1
                counts["entries"] -= 1
                counts["estimated_bytes"] -= size
        return removed

    def shutdown(self) -> None:
        self.stop(timeout=None)
