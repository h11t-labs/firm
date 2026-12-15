"""Exact search fields shared by stateless readers. Integrity checks read original bodies."""

from __future__ import annotations

import json
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from ...event_format import canonical
from .journal import _FIELDS, _MAX_PROJECTION, EventRef, project

if TYPE_CHECKING:
    from .store import S3Storage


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
    def decode(cls, ref: EventRef, values: list[Any]) -> SearchEntry:
        when, action, subject_type, subject_id, actor_type, actor_id, correlation, links = values
        return cls(
            ref,
            datetime.fromisoformat(when),
            action,
            subject_type,
            subject_id,
            actor_type,
            actor_id,
            correlation,
            frozenset((k, v) for k, v in links),
        )

    def matches(self, wanted: dict[str, str], since: datetime | None) -> bool:
        if since is not None and self.created_at < since:
            return False
        if "related_type" in wanted:
            pair = (wanted["related_type"], wanted["related_id"])
            if pair != (self.subject_type, self.subject_id) and pair not in self.references:
                return False
        return all(getattr(self, name) == wanted[name] for name in _FIELDS if name in wanted)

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
    """Scan exact fields from the published pages. Only fetch exceptional bodies."""

    def __init__(self, storage: S3Storage) -> None:
        self.storage = storage
        self._snapshot: ContextVar[list[SearchEntry] | None] = ContextVar("s3_search", default=None)

    @contextmanager
    def snapshot(self) -> Generator[None, None, None]:
        """One membership view for dashboard totals, facets and pagination."""
        token = self._snapshot.set(list(self._projections(None)))
        try:
            yield
        finally:
            self._snapshot.reset(token)

    def _projections(self, route: str | None) -> Iterator[SearchEntry]:
        for batch in self.storage.journal.batches(route):
            yield from self._decode(batch)

    def _decode(self, batch: list[EventRef]) -> Iterator[SearchEntry]:
        missing = [r for r in batch if not r.projection]
        extra = {row["id"]: project(row) for row in self.storage.iter_events(missing)}
        for ref in batch:
            values = ref.projection or extra.get(ref.id)
            if values:
                yield SearchEntry.decode(ref, values)

    def refresh(self) -> int:
        """Explicit repair of derived fields, independent of automatic publication."""
        journal = self.storage.journal
        written = 0
        with self.storage.claim() as view:
            for key in journal.store.iter_keys(journal.layout.batches):
                number = journal._number(key)
                page, tag = journal._read(number)
                updated = []
                for ref in page:
                    view._renew()
                    if ref.etag is None:
                        updated.append(ref)
                        continue
                    current = journal.store.read_tagged(journal.layout.event(ref.entry_id))
                    if current is None:
                        updated.append(ref)
                        continue
                    body, etag = current
                    if etag != ref.etag:
                        updated.append(ref)
                        continue
                    values = project(json.loads(body))
                    journal.publish_routes(number, journal.routes(values))
                    updated.append(
                        EventRef(
                            ref.id,
                            ref.entry_id,
                            etag,
                            ref.version,
                            values if len(canonical(values)) <= _MAX_PROJECTION else [],
                        )
                    )
                if [r.encode() for r in updated] != [r.encode() for r in page] and journal.replace(
                    number, updated, tag
                ):
                    written += 1
        return written

    def route(self, wanted: dict[str, str]) -> str | None:
        journal = self.storage.journal
        if "related_type" in wanted:
            return journal.route("object", wanted["related_type"], wanted["related_id"])
        if wanted.get("correlation_id"):
            return journal.route("correlation", wanted["correlation_id"])
        if wanted.get("subject_type") and wanted.get("subject_id"):
            return journal.route("object", wanted["subject_type"], wanted["subject_id"])
        if wanted.get("actor_type") and wanted.get("actor_id"):
            return journal.route("actor", wanted["actor_type"], wanted["actor_id"])
        return None

    def newest(self, wanted: dict[str, str], since: datetime | None) -> Iterator[list[EventRef]]:
        """A limited timeline needs only matching pages and the returned event bodies."""
        route = self.route(wanted)
        for page in self.storage.journal.newest(route):
            if not wanted and since is None:
                yield page
            else:
                yield [item.ref for item in self._decode(page) if item.matches(wanted, since)]

    def search(self, wanted: dict[str, str], *, since: datetime | None = None) -> list[SearchEntry]:
        snapshot = self._snapshot.get()
        entries = self._projections(self.route(wanted)) if snapshot is None else snapshot
        result = [item for item in entries if item.matches(wanted, since)]
        result.reverse()
        return result
