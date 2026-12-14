"""Immutable event objects and append-only batches assigning stable numeric coordinates.

An event is committed by its conditional PUT. Discovery assigns numbers only to *visible*
entries. Readers racing to append at the same coordinate converge on the first manifest.
A late event always joins a subsequent batch, even when its timestamp predates a seal.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import Any

from ...event_format import canonical
from ...object_store import ObjectConflict, ObjectStore, Receipt
from ...prepared import PreparedEvent, decode_prepared
from .layout import Layout

BATCH_SIZE = 1000


@dataclass(frozen=True, order=True)
class EventRef:
    id: int
    entry_id: str


@dataclass(frozen=True)
class Journal:
    store: ObjectStore
    layout: Layout

    def append(self, prepared: PreparedEvent) -> Receipt:
        fields = decode_prepared(prepared)
        return self.store.put(self.layout.event(fields["entry_id"]), prepared.body.encode())

    def _page(self, start: int) -> str:
        return f"{self.layout.batches}{start:020d}.json"

    def _assign(self, start: int, refs: Sequence[EventRef]) -> bool:
        return self.store.swap(
            self._page(start), canonical([[ref.id, ref.entry_id] for ref in refs]), etag=None
        )

    def _live(self) -> set[str]:
        return {self.layout.parse_event(key) for key in self.store.iter_keys(self.layout.events)}

    def batches(self) -> Iterator[list[EventRef]]:
        """Resolve existing coordinates before assigning newly discovered events.

        Read the manifest list *before* listing live objects. Every coordinate we
        observe must have had its event published by the time we list events.
        On losing a conditional append, refresh membership before consuming the
        winner: it can include a late event with a lower ULID than our candidates.
        """
        manifests = list(self.store.iter_keys(self.layout.batches))
        live = self._live()
        start = 1
        for key in manifests:
            if key != self._page(start):
                raise ObjectConflict("discontinuous S3 audit batch sequence")
            page = self._read(key, start)
            start = page[-1].id + 1
            yield [ref for ref in page if ref.entry_id in live]
            live.difference_update(ref.entry_id for ref in page)
        pending = sorted(live)
        for offset in range(0, len(pending), BATCH_SIZE):
            keys = live.intersection(pending[offset : offset + BATCH_SIZE])
            while keys:
                page = [EventRef(start + i, entry) for i, entry in enumerate(sorted(keys))]
                if not self._assign(start, page):
                    page = self._read(self._page(start), start)
                    current = self._live()
                    # A winner may have assigned candidates from a later chunk.
                    live.intersection_update(current)
                    yield [ref for ref in page if ref.entry_id in current]
                else:
                    yield page
                start = page[-1].id + 1
                live.difference_update(ref.entry_id for ref in page)
                keys.intersection_update(live)

    def _read(self, key: str, start: int) -> list[EventRef]:
        body, _ = self.store.read(key)
        page = [EventRef(*item) for item in json.loads(body)]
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
