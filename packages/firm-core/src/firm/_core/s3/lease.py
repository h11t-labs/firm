"""Renewable stream maintenance lease."""

from __future__ import annotations

import json
import time
from datetime import datetime, timedelta
from uuid import uuid4

from ..clock import now_utc
from .objects import ObjectStore


class StorageBusy(RuntimeError):
    """Another process holds the storage maintenance lease."""


class Lease:
    """The exclusive maintenance lease: one small object, taken and renewed by CAS."""

    def __init__(self, store: ObjectStore, key: str, *, ttl: float) -> None:
        self.store = store
        self.key = key
        self.ttl = ttl
        self.holder = uuid4().hex
        self._renewed = 0.0

    def _body(self, expires: datetime) -> bytes:
        return json.dumps(
            {"holder": self.holder, "expires": expires.isoformat()},
            sort_keys=True,
            separators=(",", ":"),
        ).encode()

    def acquire(self, wait: float) -> None:
        deadline = time.monotonic() + wait
        while True:
            current = self.store.read_tagged(self.key)
            now = now_utc()
            if current is None:
                taken = self.store.swap(self.key, self._body(now + self._span), etag=None)
            else:
                data, etag = current
                try:
                    state = json.loads(data)
                    expires = datetime.fromisoformat(state["expires"])
                    holder = state["holder"]
                except (ValueError, KeyError, TypeError):
                    expires, holder = now, None  # a malformed lease is free to take over
                if holder != self.holder and expires > now:
                    taken = False
                else:
                    taken = self.store.swap(self.key, self._body(now + self._span), etag=etag)
            if taken:
                self._renewed = time.monotonic()
                return
            if time.monotonic() >= deadline:
                raise StorageBusy("another process holds the S3 maintenance lease")
            time.sleep(min(1.0, max(0.05, wait / 20)))

    @property
    def _span(self) -> timedelta:
        return timedelta(seconds=self.ttl)

    def renew(self, *, force: bool = False) -> None:
        """Extend the lease when a third of it has passed; fail if someone else took it."""
        if not force and time.monotonic() - self._renewed < self.ttl / 3:
            return
        current = self.store.read_tagged(self.key)
        state = json.loads(current[0]) if current else {}
        if (
            current is None
            or state.get("holder") != self.holder
            or datetime.fromisoformat(state["expires"]) <= now_utc()
        ):
            raise StorageBusy("the S3 maintenance lease was lost")
        if not self.store.swap(self.key, self._body(now_utc() + self._span), etag=current[1]):
            raise StorageBusy("the S3 maintenance lease was lost")
        self._renewed = time.monotonic()

    def release(self) -> None:
        current = self.store.read_tagged(self.key)
        if current is None:
            return
        try:
            mine = json.loads(current[0]).get("holder") == self.holder
        except ValueError:
            mine = False
        if mine:
            self.store.swap(self.key, self._body(now_utc() - timedelta(seconds=1)), etag=current[1])
