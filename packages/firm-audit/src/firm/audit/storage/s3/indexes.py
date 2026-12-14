"""Rebuildable process-local search projections. Never consulted by integrity or pruning."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime
from threading import Lock
from typing import TYPE_CHECKING, Any

from .journal import EventRef

if TYPE_CHECKING:
    from .store import S3Storage

_FIELDS = ("action", "subject_type", "subject_id", "actor_type", "actor_id", "correlation_id")
_CACHE_LIMIT = 50000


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

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> SearchEntry:
        return cls(
            EventRef(row["id"], row["entry_id"]),
            datetime.fromisoformat(row["created_at"]),
            row["action"],
            row.get("subject_type"),
            row.get("subject_id"),
            row.get("actor_type"),
            row.get("actor_id"),
            row.get("correlation_id"),
        )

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
        self._entries: OrderedDict[EventRef, SearchEntry] = OrderedDict()

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()

    def search(self, wanted: dict[str, str], *, since: datetime | None = None) -> list[SearchEntry]:
        if not wanted.keys() <= set(_FIELDS):
            raise ValueError("invalid event filter")
        result = []
        for batch in self.storage.journal.batches():
            with self._lock:
                found = {r: self._entries[r] for r in batch if r in self._entries}
            missing = [r for r in batch if r not in found]
            if missing:
                fresh = [SearchEntry.from_row(row) for row in self.storage.iter_events(missing)]
                found.update((item.ref, item) for item in fresh)
                with self._lock:
                    self._entries.update(found)
                    while len(self._entries) > _CACHE_LIMIT:
                        self._entries.popitem(last=False)
            result.extend(
                found[r]
                for r in batch
                if r in found
                and (since is None or found[r].created_at >= since)
                and all(getattr(found[r], name) == value for name, value in wanted.items())
            )
        result.reverse()
        return result
