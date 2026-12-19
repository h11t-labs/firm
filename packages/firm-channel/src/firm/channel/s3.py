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
from .._core.s3.state import Document, Documents
from .channel import ONE_DAY_SECONDS, Callback
from .keys import normalize_channel


@dataclass(eq=False)
class _Subscription:
    callback: Callback
    cursor: int


class S3Channel(Documents):
    """One bounded window per topic. Full windows reject writes until space frees up."""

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
        on_error: Callable[[BaseException], None] = default_on_error,
    ) -> None:
        if not (0 < polling_interval < math.inf and 0 <= message_retention < math.inf):
            raise ValueError("invalid polling interval or retention")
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

    def _trim(self, doc: Document) -> tuple[bool, int]:
        cutoff = (now_utc() - timedelta(seconds=self.message_retention)).isoformat(
            timespec="microseconds"
        )
        messages = doc.get("messages", [])
        doc["messages"] = [row for row in messages if row[1] >= cutoff]
        removed = len(messages) - len(doc["messages"])
        return bool(removed), removed

    def trim(self, channel: str | bytes | None = None) -> int:
        """Keep the sequence even after the last message expires."""
        if channel is not None:
            return self._change(self._topic(channel), self._trim)
        return sum(self._change(key, self._trim) for key in self.store.iter_keys(self.root))

    def broadcast(self, channel: str | bytes, payload: str | bytes) -> None:
        data = b64encode(payload.encode() if isinstance(payload, str) else payload).decode()

        def append(doc: Document) -> tuple[bool, None]:
            if self.auto_trim:
                self._trim(doc)
            seq = doc.get("sequence", 0) + 1
            doc["sequence"] = seq
            doc.setdefault("messages", []).append(
                [seq, now_utc().isoformat(timespec="microseconds"), data]
            )
            return True, None

        self._change(self._topic(channel), append)
        self._listener.wake()

    def subscribe(self, channel: str | bytes, callback: Callback) -> None:
        key = self._topic(channel)
        with self._lock:
            if self._closed:
                raise RuntimeError("channel is closed")
            doc, _ = self._read(key)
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
                doc, _ = self._read(key)
            except Exception as exc:
                self._listener.report(exc)
                continue
            for seq, _, payload in doc.get("messages", []):
                with self._lock:
                    targets = [sub for sub in self._subscriptions.get(key, []) if sub.cursor < seq]
                    if not targets:
                        continue
                    data = b64decode(payload, validate=True)
                    for sub in targets:
                        sub.cursor = seq
                for sub in targets:
                    if self._listener.stopping:
                        return delivered
                    with contextlib.suppress(Exception):
                        sub.callback(data)
                    delivered += 1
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
