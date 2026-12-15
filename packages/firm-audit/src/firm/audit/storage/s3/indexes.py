"""Rebuildable search projections on S3 and in memory. Never consulted by integrity or pruning."""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime
from itertools import groupby
from threading import Lock
from typing import TYPE_CHECKING, Any

from ...._core.s3.objects import MAX_OBJECT_BYTES, digest
from ...event_format import canonical
from ...serialization import link_pairs
from .journal import EventRef

if TYPE_CHECKING:
    from .store import S3Storage

_FIELDS = ("action", "subject_type", "subject_id", "actor_type", "actor_id", "correlation_id")
_CACHE_LIMIT = 50000
_PAGE_SIZE = 512


def _page(event_id: int) -> int:
    return (event_id - 1) // _PAGE_SIZE


@dataclass(frozen=True)
class SearchEntry:
    ref: EventRef
    created_at: datetime
    action: str
    subject_type: str | None
    subject_id: str | None
    actor_type: str | None
    actor_id: str | None
    correlation_id: str | None
    references: frozenset[tuple[str, str]]

    @classmethod
    def from_row(cls, ref: EventRef, row: dict[str, Any]) -> SearchEntry:
        return cls(
            ref,
            datetime.fromisoformat(row["created_at"]),
            row["action"],
            row.get("subject_type"),
            row.get("subject_id"),
            row.get("actor_type"),
            row.get("actor_id"),
            row.get("correlation_id"),
            frozenset(link_pairs(row.get("context"))),
        )

    def encode(self) -> list[Any]:
        return [
            self.ref.id,
            self.ref.entry_id,
            self.ref.etag,
            self.created_at.isoformat(),
            *(getattr(self, name) for name in _FIELDS),
            sorted(self.references),
        ]

    def sort_key(self, name: str) -> tuple[Any, ...]:
        if name == "id":
            return (self.ref.id,)
        if name == "created_at":
            return (self.created_at,)
        if name in {"subject", "actor"}:
            values = (getattr(self, name + "_type"), getattr(self, name + "_id"))
        else:
            values = (getattr(self, name),)
        return tuple((v is not None, v or "") for v in values)


class Index:
    """Cache only filter values. A fresh event listing determines membership on every search."""

    def __init__(self, storage: S3Storage) -> None:
        self.storage = storage
        self._lock = Lock()
        self._entries: dict[EventRef, SearchEntry] = {}

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()

    def _pages(self) -> Iterator[tuple[str, list[EventRef]]]:
        for number, group in groupby(self.storage.journal.entries(), lambda ref: _page(ref.id)):
            yield self.storage.layout.search_page(number), list(group)

    def invalidate(self, ids: Iterable[int]) -> None:
        keys = {self.storage.layout.search_page(_page(event_id)) for event_id in ids}
        if keys:
            # Avoid creating delete markers in buckets that never enabled the index.
            present = self.storage.store.iter_keys(self.storage.layout.search)
            self.storage.store.delete_keys([key for key in present if key in keys])
        self.clear()

    def _load(self, key: str, refs: list[EventRef]) -> dict[EventRef, SearchEntry]:
        try:
            body, _ = self.storage.store.read(key)
            checksum, data = body.split(b"\n", 1)
            if checksum != digest(data).encode():
                return {}
            live = {ref.id: ref for ref in refs}
            found = {}
            for num, entry, tag, when, *fields, links in json.loads(data):
                ref = live.get(num)
                if ref and tag and (ref.entry_id, ref.etag) == (entry, tag):
                    found[ref] = SearchEntry(
                        ref,
                        datetime.fromisoformat(when),
                        *fields,
                        frozenset((kind, value) for kind, value in links),
                    )
            return found
        except (FileNotFoundError, TypeError, ValueError):
            return {}

    def _fetch(self, refs: list[EventRef]) -> dict[EventRef, SearchEntry]:
        by_id = {ref.id: ref for ref in refs}
        return {
            by_id[row["id"]]: SearchEntry.from_row(by_id[row["id"]], row)
            for row in self.storage.iter_events(refs)
        }

    def refresh(self) -> int:
        """Publish independently replaceable pages under the stream maintenance lease."""
        written = 0
        store = self.storage.store
        with self.storage.claim() as view:
            existing = dict(store.iter_objects(self.storage.layout.search))
            for key, refs in self._pages():
                view._renew()
                found = self._load(key, refs) if key in existing else {}
                if len(found) == len(refs):
                    continue
                found.update(self._fetch([ref for ref in refs if ref not in found]))
                data = canonical([found[r].encode() for r in refs if r in found and r.etag])
                body = digest(data).encode() + b"\n" + data
                if len(body) > MAX_OBJECT_BYTES:
                    continue
                view._renew()
                if store.swap(key, body, etag=existing.get(key)):
                    written += 1
        return written

    def _projections(self) -> Iterator[SearchEntry]:
        existing = None
        for key, refs in self._pages():
            with self._lock:
                found = {
                    r: self._entries[r]
                    for r in refs
                    if r.etag and r in self._entries and self._entries[r].ref.etag == r.etag
                }
            if len(found) < len(refs):
                if existing is None:
                    existing = set(self.storage.store.iter_keys(self.storage.layout.search))
                if key in existing:
                    found.update(self._load(key, refs))
                found.update(self._fetch([r for r in refs if r not in found]))
                with self._lock:
                    # Keep a stable subset even for sequential scans larger than the cache.
                    for ref, item in found.items():
                        if ref in self._entries or len(self._entries) < _CACHE_LIMIT:
                            self._entries[ref] = item
            yield from (found[r] for r in refs if r in found)

    def search(self, wanted: dict[str, str], *, since: datetime | None = None) -> list[SearchEntry]:
        related = None
        if "related_type" in wanted:
            wanted = wanted.copy()
            related = (wanted.pop("related_type"), wanted.pop("related_id"))
        if not wanted.keys() <= set(_FIELDS):
            raise ValueError("invalid event filter")
        result = [
            item
            for item in self._projections()
            if (since is None or item.created_at >= since)
            and (
                related is None
                or related == (item.subject_type, item.subject_id)
                or related in item.references
            )
            and all(getattr(item, name) == value for name, value in wanted.items())
        ]
        result.reverse()
        return result
