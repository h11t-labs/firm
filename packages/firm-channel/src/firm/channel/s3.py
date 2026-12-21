"""Low-volume S3 pub/sub with per-topic commit order and independent subscriber cursors."""

from __future__ import annotations

import contextlib
import math
import threading
from base64 import b64decode, b64encode
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from .._core.clock import now_utc
from .._core.poller import InterruptiblePoller, default_on_error
from .._core.s3.objects import digest
from .._core.s3.state import PAGE_SIZE, Document, Paged, encode
from .channel import ONE_DAY_SECONDS, Callback
from .keys import normalize_channel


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
        region: str | None = None,
        endpoint_url: str | None = None,
        message_retention: float = ONE_DAY_SECONDS,
        polling_interval: float = 1.0,
        auto_trim: bool = True,
        trim_batch_size: int | None = None,
        on_error: Callable[[BaseException], None] = default_on_error,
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
            region=region,
            endpoint_url=endpoint_url,
        )
        self.message_retention = message_retention
        self.auto_trim = auto_trim
        self._lock = threading.Lock()
        self._subscriptions: dict[str, list[_Subscription]] = {}
        self._listener = _Listener(self, polling_interval, on_error)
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
        topics = messages = size = 0
        for key in self.store.iter_keys(self.root):
            topics += 1
            for page, _ in self._pages(key):
                rows = self._read(page)[0].get("messages", [])
                messages += len(rows)
                size += sum(len(b64decode(r[2])) for r in rows)
        return {"topics": topics, "messages": messages, "payload_bytes": size}

    def broadcast(self, channel: str | bytes, payload: str | bytes) -> None:
        data = b64encode(payload.encode() if isinstance(payload, str) else payload).decode()
        key = self._topic(channel)

        def append(doc: Document, seq: int) -> bool:
            messages = doc.setdefault("messages", [])
            if messages and len(encode(messages)) + len(data) > 256 * 1024:
                return False
            messages.append([seq, now_utc().isoformat(timespec="microseconds"), data])
            if self.auto_trim:
                self._trim(doc)
            return True

        seq = self._append(key, append)
        self._listener.wake()
        # Sweep at most one older segment per broadcast. A maintenance
        # failure after publication must not cause the producer to resend.
        previous = (seq - 1) // PAGE_SIZE
        if self.auto_trim and previous:
            try:
                self._change(self._page(key, seq % previous), self._trim)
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
                last = self._latest(key)
                for number in range(first, last + 1):
                    doc, _ = self._read(self._page(key, number))
                    delivered += self._dispatch_page(key, doc)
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
