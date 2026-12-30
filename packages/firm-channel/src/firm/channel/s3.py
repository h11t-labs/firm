"""Low-volume S3 pub/sub with per-topic commit order and independent subscriber cursors."""

from __future__ import annotations

import contextlib
import heapq
import math
import re
import secrets
import threading
from base64 import b64decode, b64encode
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import chain
from typing import Any

from .._core.clock import now_utc
from .._core.poller import InterruptiblePoller, default_on_error
from .._core.s3.objects import digest
from .._core.s3.state import PAGE_SIZE, Document, Paged, encode
from .channel import ONE_DAY_SECONDS, Callback
from .keys import normalize_channel


def _utc_bound(value: str) -> str:
    if not value:
        return ""
    instant = datetime.fromisoformat(value)
    if instant.tzinfo is not None:
        instant = instant.astimezone(UTC).replace(tzinfo=None)
    return instant.isoformat(timespec="microseconds")


@dataclass(eq=False)
class _Subscription:
    callback: Callback
    cursor: int


class S3Channel(Paged):
    """Ordered, independently retained message pages per topic."""

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str = "firm-channel",
        client: Any = None,
        max_publishers: int | None = None,
        region: str | None = None,
        endpoint_url: str | None = None,
        message_retention: float = ONE_DAY_SECONDS,
        polling_interval: float = 1.0,
        auto_trim: bool = True,
        trim_batch_size: int | None = None,
        on_error: Callable[[BaseException], None] | None = None,
    ) -> None:
        if not (0 < polling_interval < math.inf and 0 <= message_retention < math.inf):
            raise ValueError("invalid polling interval or retention")
        if trim_batch_size is not None and (
            type(trim_batch_size) is not int or trim_batch_size < 1
        ):
            raise ValueError("invalid trim batch size")
        self.trim_batch_size = trim_batch_size
        super().__init__(
            bucket,
            prefix=prefix,
            kind="topics",
            client=client,
            max_publishers=max_publishers,
            region=region,
            endpoint_url=endpoint_url,
        )
        self.message_retention = message_retention
        self.auto_trim = auto_trim
        self._lock = threading.Lock()
        self._subscriptions: dict[str, list[_Subscription]] = {}
        self.on_error = on_error if on_error is not None else default_on_error
        self._listener = _Listener(self, polling_interval, self.on_error)
        self._tails: dict[str, tuple[int, str]] = {}
        self._started = False
        self._closed = False

    def _topic(self, channel: str | bytes) -> str:
        return self.root + digest(normalize_channel(channel))

    def _trim(self, doc: Document, budget: int | None = None) -> tuple[bool, int]:
        cutoff = (now_utc() - timedelta(seconds=self.message_retention)).isoformat(
            timespec="microseconds"
        )
        messages = doc.get("messages", [])
        remaining = budget if budget is not None else self.trim_batch_size
        keep = []
        for row in messages:
            if row[1] >= cutoff or remaining == 0:
                keep.append(row)
            elif remaining is not None:
                remaining -= 1
        doc["messages"] = keep
        removed = len(messages) - len(doc["messages"])
        if removed:
            self._retire_if_empty(doc, "messages")
        return bool(removed), removed

    def inspect_page(self, cursor: str = "", limit: int = 25) -> Document:
        keys, following = self._directory(cursor, limit)
        rows = []
        for key in keys:
            doc, _ = self._read(self._page(key, self._latest(key)))
            messages = doc.get("messages", [])
            rows.append(
                {
                    "topic": key.removeprefix(self.root),
                    "sequence": doc.get("sequence", 0),
                    "latest_page_messages": len(messages),
                    "last_at": messages[-1][1] if messages else "—",
                }
            )
        return {"rows": rows, "next": following}

    def message_page(
        self, topic: str, cursor: str = "", limit: int = 25, *, since: str = "", until: str = ""
    ) -> Document:
        """Newest message metadata for a topic digest. Times are UTC ISO strings."""
        if not re.fullmatch("[a-f0-9]{64}", topic) or not 1 <= limit <= 100:
            raise ValueError("invalid topic or page size")
        if cursor and not re.fullmatch("[1-9][0-9]{0,21}", cursor):
            raise ValueError("invalid cursor")
        since, until = _utc_bound(since), _utc_bound(until)
        base = self.root + topic
        before = int(cursor) if cursor else None
        after = self._page(base, (before - 1) // PAGE_SIZE + 1) if before else ""
        pages = self.store.iter_objects(self._prefix(base), after=after, skip_empty=True)
        rows = []
        for key, _ in chain(pages, [(base, None)]):
            for seq, stamp, data in reversed(self._read(key)[0].get("messages", [])):
                if (before and seq >= before) or stamp < since or (until and stamp >= until):
                    continue
                if len(rows) == limit:
                    return {"rows": rows, "next": str(rows[-1]["sequence"])}
                rows.append({"sequence": seq, "created": stamp, "bytes": len(b64decode(data))})
        return {"rows": rows, "next": ""}

    def trim(self, channel: str | bytes | None = None) -> int:
        """Keep the sequence even after the last message expires."""
        topics = [self._topic(channel)] if channel is not None else self.store.iter_keys(self.root)
        removed = 0
        for key in topics:
            for page, _ in self._pages(key):
                budget = None if self.trim_batch_size is None else self.trim_batch_size - removed
                removed += self._change(page, lambda doc, n=budget: self._trim(doc, n))
                if removed == self.trim_batch_size:
                    return removed
        return removed

    def summary(self) -> dict[str, int]:
        return self.overview(0)["summary"]

    def overview(self, limit: int = 25) -> Document:
        """One explicit namespace scan, retaining only bounded metadata samples."""
        if not 0 <= limit <= 100:
            raise ValueError("invalid overview limit")
        topics = messages = size = 0
        recent: list[tuple[str, str, int, int]] = []
        top: list[tuple[int, str, str]] = []
        for key in self.store.iter_keys(self.root):
            topics += 1
            name = key.removeprefix(self.root)
            count = 0
            last = ""
            pages = self.store.iter_objects(self._prefix(key), skip_empty=True)
            for page, _ in chain([(key, None)], pages):
                for ident, stamp, data in self._read(page)[0].get("messages", []):
                    length = len(b64decode(data))
                    last = max(last, stamp)
                    size += length
                    count += 1
                    heapq.heappush(recent, (stamp, name, ident, length))
                    if len(recent) > limit:
                        heapq.heappop(recent)
            if count:
                messages += count
                heapq.heappush(top, (count, name, last))
                if len(top) > limit:
                    heapq.heappop(top)
        return {
            "summary": {"topics": topics, "messages": messages, "payload_bytes": size},
            "top": [
                {"messages": n, "topic": name, "last_at": stamp}
                for n, name, stamp in sorted(top, reverse=True)
            ],
            "recent": [
                {"created": stamp, "topic": name, "sequence": ident, "bytes": length}
                for stamp, name, ident, length in sorted(recent, reverse=True)
            ],
        }

    def broadcast(self, channel: str | bytes, payload: str | bytes) -> None:
        self.broadcast_many(channel, [payload])

    def broadcast_many(self, channel: str | bytes, payloads: Sequence[str | bytes]) -> None:
        """Commit a batch on one page. Seal a short preceding page if necessary."""
        if isinstance(payloads, (str, bytes)) or not 1 <= len(payloads) <= PAGE_SIZE:
            raise ValueError("expected a batch of 1 to 128 messages")
        with self._publish_slot():
            data = [b64encode(p.encode() if isinstance(p, str) else p).decode() for p in payloads]
            self._broadcast(channel, data)

    def _broadcast(self, channel: str | bytes, data: list[str]) -> None:
        key = self._topic(channel)
        size = sum(map(len, data))

        def append(doc: Document, seq: int) -> bool:
            messages = doc.setdefault("messages", [])
            if messages and len(encode(messages)) + size > 256 * 1024:
                return False
            stamp = now_utc().isoformat(timespec="microseconds")
            messages.extend([seq + offset, stamp, item] for offset, item in enumerate(data))
            if self.auto_trim:
                self._trim(doc)
            return True

        seq = self._append(key, append, count=len(data))
        self._listener.wake()
        # Sweep at most one older segment per broadcast. A maintenance
        # failure after publication must not cause the producer to resend.
        previous = (seq - 1) // PAGE_SIZE
        if self.auto_trim and previous:
            try:
                # Every sealed page, including page zero, must remain reachable
                # even when large messages leave sequence gaps.
                self._change(self._page(key, secrets.randbelow(previous)), self._trim)
            except Exception as exc:
                self._listener.report(exc)

    def subscribe(self, channel: str | bytes, callback: Callback) -> None:
        key = self._topic(channel)
        with self._lock:
            if self._closed:
                raise RuntimeError("channel is closed")
            doc, _ = self._read(self._page(key, self._latest(key)))
            self._subscriptions.setdefault(key, []).append(
                _Subscription(callback, doc.get("sequence", 0))
            )
            if not self._started:
                self._listener.start()
                self._started = True

    def unsubscribe(self, channel: str | bytes, callback: Callback) -> None:
        key = self._topic(channel)
        with self._lock:
            subs = self._subscriptions.get(key, [])
            for sub in subs:
                if sub.callback == callback:
                    subs.remove(sub)
                    break
            if not subs:
                self._subscriptions.pop(key, None)
                self._tails.pop(key, None)

    def _dispatch_new(self) -> int:
        with self._lock:
            topics = list(self._subscriptions)
        delivered = 0
        for key in topics:
            if self._listener.stopping:
                break
            try:
                with self._lock:
                    subs = self._subscriptions.get(key)
                    if not subs:
                        continue
                    first = min(sub.cursor for sub in subs) // PAGE_SIZE
                    tail = self._tails.get(key)
                # A successor cannot exist before this page is sealed. Probe the
                # cursor directly, even across byte gaps and zero-byte fences.
                for number in range(first, first + 64):
                    path = self._page(key, number)
                    etag = tail[1] if tail and tail[0] == number else None
                    current = self.store.read_changed(path, etag)
                    if current is None:
                        break
                    doc, _ = self._decode(path, current)
                    delivered += self._dispatch_page(key, doc)
                    if doc.get("sequence", 0) < (number + 1) * PAGE_SIZE:
                        # Only skip a page after every current subscriber has caught up.
                        with self._lock:
                            active = self._subscriptions.get(key)
                            if active and all(sub.cursor >= doc["sequence"] for sub in active):
                                self._tails[key] = (number, current[1])
                        break
                else:
                    self._listener.wake()
            except Exception as exc:
                self._listener.report(exc)
        return delivered

    def _dispatch_page(self, key: str, doc: Document) -> int:
        delivered = 0
        for seq, _, payload in doc.get("messages", []):
            with self._lock:
                targets = [sub for sub in self._subscriptions.get(key, []) if sub.cursor < seq]
                if not targets:
                    continue
                try:
                    data = b64decode(payload, validate=True)
                except (ValueError, TypeError) as exc:
                    bad = exc
                else:
                    bad = None
                for sub in targets:
                    sub.cursor = seq
            if bad is not None:
                self._listener.report(bad)
                continue
            for sub in targets:
                if self._listener.stopping:
                    return delivered
                with contextlib.suppress(Exception):
                    sub.callback(data)
                delivered += 1
        with self._lock:
            for sub in self._subscriptions.get(key, []):
                sub.cursor = max(sub.cursor, doc.get("sequence", 0))
        return delivered

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._subscriptions.clear()
            self._tails.clear()
        if self._started:
            self._listener.stop(timeout=None)
        super().close()


class _Listener(InterruptiblePoller):
    def __init__(
        self, owner: S3Channel, interval: float, report: Callable[[BaseException], None]
    ) -> None:
        super().__init__(interval, name="firm-s3-channel", on_error=report)
        self.owner = owner
        self.report = report

    def poll(self) -> int:
        return self.owner._dispatch_new()
