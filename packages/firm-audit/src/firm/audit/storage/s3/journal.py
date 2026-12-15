"""Immutable event objects and append-only batches assigning stable numeric coordinates.

An event is committed by its conditional PUT. Discovery assigns numbers only to *visible*
entries. Readers racing to append at the same coordinate converge on the first manifest.
A late event always joins a subsequent batch, even when its timestamp predates a seal.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from threading import Lock
from typing import Any

from ...._core.s3.objects import ObjectConflict, ObjectStore, Receipt
from ...event_format import canonical
from ...prepared import PreparedEvent, decode_prepared
from .layout import Layout

BATCH_SIZE = 1000


@dataclass(frozen=True, order=True)
class EventRef:
    id: int
    entry_id: str
    etag: str | None = field(default=None, compare=False)


@dataclass(frozen=True)
class Journal:
    store: ObjectStore
    layout: Layout
    _cache: dict[str, tuple[str, list[EventRef]]] = field(default_factory=dict, compare=False)
    _lock: Lock = field(default_factory=Lock, compare=False)

    def _manifest(self, key: str, start: int, etag: str | None) -> list[EventRef]:
        # Keep a bounded prefix. LRU would evict every page on sequential scans over capacity.
        if not etag:
            return self._read(key, start)
        with self._lock:
            cached = self._cache.get(key)
        if cached and cached[0] == etag:
            return cached[1]
        body, actual = self.store.read_tagged(key) or (None, None)
        if body is None or actual != etag:
            raise ObjectConflict("S3 audit batch changed during discovery")
        page = self._decode(body, start)
        with self._lock:
            if start <= 50000:
                self._cache[key] = (etag, page)
        return page

    def append(self, prepared: PreparedEvent) -> Receipt:
        fields = decode_prepared(prepared)
        return self.store.put(self.layout.event(fields["entry_id"]), prepared.body.encode())

    def _page(self, start: int) -> str:
        return f"{self.layout.batches}{start:020d}.json"

    def _assign(self, start: int, refs: Sequence[EventRef]) -> bool:
        return self.store.swap(
            self._page(start), canonical([[ref.id, ref.entry_id] for ref in refs]), etag=None
        )

    def _live(self) -> dict[str, str | None]:
        return {
            self.layout.parse_event(key): tag
            for key, tag in self.store.iter_objects(self.layout.events)
        }

    def batches(self) -> Iterator[list[EventRef]]:
        """Resolve existing coordinates before assigning newly discovered events.

        Read the manifest list *before* listing live objects. Every coordinate we
        observe must have had its event published by the time we list events.
        On losing a conditional append, refresh membership before consuming the
        winner: it can include a late event with a lower ULID than our candidates.
        """
        manifests = list(self.store.iter_objects(self.layout.batches))
        tags = self._live()
        live = set(tags)
        start = 1
        for key, tag in manifests:
            if key != self._page(start):
                raise ObjectConflict("discontinuous S3 audit batch sequence")
            page = self._manifest(key, start, tag)
            start = page[-1].id + 1
            yield [
                EventRef(ref.id, ref.entry_id, tags[ref.entry_id])
                for ref in page
                if ref.entry_id in live
            ]
            live.difference_update(ref.entry_id for ref in page)
        pending = sorted(live)
        for offset in range(0, len(pending), BATCH_SIZE):
            keys = live.intersection(pending[offset : offset + BATCH_SIZE])
            while keys:
                page = [
                    EventRef(start + i, entry, tags[entry]) for i, entry in enumerate(sorted(keys))
                ]
                if not self._assign(start, page):
                    page = self._read(self._page(start), start)
                    current = self._live()
                    # A winner may have assigned candidates from a later chunk.
                    live.intersection_update(current)
                    yield [
                        EventRef(ref.id, ref.entry_id, current[ref.entry_id])
                        for ref in page
                        if ref.entry_id in current
                    ]
                else:
                    yield page
                start = page[-1].id + 1
                live.difference_update(ref.entry_id for ref in page)
                keys.intersection_update(live)

    def _read(self, key: str, start: int) -> list[EventRef]:
        body, _ = self.store.read(key)
        return self._decode(body, start)

    def _decode(self, body: bytes, start: int) -> list[EventRef]:
        page = [EventRef(num, entry) for num, entry in json.loads(body)]
        if not 1 <= len(page) <= BATCH_SIZE:
            raise ObjectConflict("invalid S3 audit batch size")
        for ref in page:
            if type(ref.id) is not int or ref.id < start:
                raise ObjectConflict("invalid S3 audit batch order")
            self.layout.event(ref.entry_id)
            start = ref.id + 1
        return page

    def entries(self, after: int = 0) -> Iterator[EventRef]:
        for batch in self.batches():
            for ref in batch:
                if ref.id > after:
                    yield ref

    def restore(self, rows: Sequence[dict[str, Any]]) -> None:
        """Reserve original coordinates before publishing to an isolated stream."""
        refs = sorted(EventRef(row["id"], row["entry_id"]) for row in rows)
        if len({ref.entry_id for ref in refs}) != len(refs):
            raise ObjectConflict("archive contains duplicate entry ids")
        start = 1
        for offset in range(0, len(refs), BATCH_SIZE):
            page = refs[offset : offset + BATCH_SIZE]
            if not self._assign(start, page):
                raise ObjectConflict("restore requires an unused target")
            start = page[-1].id + 1
        for row in rows:
            fields = {k: v for k, v in row.items() if k not in {"v", "id"}}
            self.append(PreparedEvent(canonical(fields).decode()))
