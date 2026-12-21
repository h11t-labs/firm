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
from .catalog import Catalog, close_page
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

    @classmethod
    def matches_row(
        cls,
        row: dict[str, Any],
        wanted: dict[str, str],
        since: datetime | None = None,
        until: datetime | None = None,
    ) -> bool:
        """Check the fetched event before returning a hit from derived postings."""
        if not wanted and since is None and until is None:
            return True
        ref = EventRef(row["id"], row["entry_id"])
        return cls.decode(ref, project(row)).matches(wanted, since, until)

    def matches(
        self, wanted: dict[str, str], since: datetime | None, until: datetime | None = None
    ) -> bool:
        """Exact field match, within ``since <= created_at < until`` when bounds are given."""
        if since is not None and self.created_at < since:
            return False
        if until is not None and self.created_at >= until:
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
        self._snapshot: ContextVar[Catalog | None] = ContextVar("s3_search", default=None)

    @contextmanager
    def snapshot(self) -> Generator[None, None, None]:
        """One membership view for dashboard totals, facets and pagination."""
        token = self._snapshot.set(Catalog(self))
        try:
            yield
        finally:
            self._snapshot.reset(token)

    def _projections(self, route: str | None) -> Iterator[SearchEntry]:
        for batch in self.storage.journal.batches(route):
            yield from self._decode([r for r in batch if r.etag is not None])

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
            for key, _ in journal.store.iter_objects(journal.layout.batches, skip_empty=True):
                number = journal._number(key)
                page, tag = journal._read(number)
                if any(ref.unfinished for ref in page):
                    journal.settle_empty(number, page, view._renew)
                    page, tag = journal._read(number)
                if tag is None:  # fully retired meanwhile: nothing left to index
                    continue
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
                        from ...._core.s3.objects import ObjectConflict, digest

                        # Only accept a byte-equivalent canonical event. A matching
                        # timestamp or a valid JSON envelope alone proves nothing.
                        _, expected = json.loads(
                            journal.store.read(journal.layout.ticket(ref.entry_id))[0]
                        )
                        if digest(canonical(json.loads(body))) != expected:
                            raise ObjectConflict(f"changed audit values for {ref.entry_id}")
                    values = project(json.loads(body))
                    journal.publish_routes(number, journal.routes(values))
                    updated.append(
                        EventRef(
                            ref.id,
                            ref.entry_id,
                            etag,
                            ref.version,
                            values if len(canonical(values)) <= _MAX_PROJECTION else [],
                            ref.fingerprint,
                        )
                    )
                if [r.encode() for r in updated] != [r.encode() for r in page] and journal.replace(
                    number, updated, tag
                ):
                    written += 1
                from .journal import page_number

                if page_number(page[-1].id + 1) > number:
                    committed, etag = journal._read(number)
                    if etag:
                        close_page(journal, number, committed, etag)
        return written

    def route(self, wanted: dict[str, str]) -> str | None:
        journal = self.storage.journal
        if "related_type" in wanted:
            return journal.route("object", wanted["related_type"], wanted["related_id"])
        if wanted.get("correlation_id"):
            return journal.route("correlation", wanted["correlation_id"])
        if wanted.get("subject_type") and wanted.get("subject_id"):
            return journal.route("subject", wanted["subject_type"], wanted["subject_id"])
        if wanted.get("actor_type") and wanted.get("actor_id"):
            return journal.route("actor", wanted["actor_type"], wanted["actor_id"])
        return None

    @staticmethod
    def exact(wanted: dict[str, str]) -> bool:
        return set(wanted) in (
            {"subject_type", "subject_id"},
            {"actor_type", "actor_id"},
            {"correlation_id"},
            {"related_type", "related_id"},
        )

    def catalog(self) -> Catalog:
        return self._snapshot.get() or Catalog(self)

    def newest(self, wanted: dict[str, str], since: datetime | None) -> Iterator[list[EventRef]]:
        """A limited timeline needs only matching pages and the returned event bodies."""
        route = self.route(wanted)
        if wanted and not route:
            catalog = self.catalog()
            for n, _ in catalog.candidates(wanted):
                yield [
                    item.ref for item in reversed(catalog.page(n)) if item.matches(wanted, since)
                ]
            return
        if route and self.exact(wanted) and since is None:
            journal = self.storage.journal
            # Sparse postings return entry ids directly. Validate against current page tags.
            from .catalog import postings

            tags = {
                journal._number(k): tag
                for k, tag in journal.store.iter_objects(journal.layout.batches, skip_empty=True)
            }
            selected = postings(journal, route, tags)
            for n in sorted(selected, reverse=True):
                posting = selected[n]
                if posting and posting.direct:
                    yield list(reversed(posting.direct))
                else:
                    refs, _ = journal._read(n)
                    yield [
                        e.ref
                        for e in self._decode(
                            [r for r in map(journal.visible, reversed(refs)) if r.etag]
                        )
                        if e.matches(wanted, since)
                    ]
            return
        for page in self.storage.journal.newest(route):
            if not wanted and since is None:
                yield page
            else:
                yield [item.ref for item in self._decode(page) if item.matches(wanted, since)]

    def search(self, wanted: dict[str, str], *, since: datetime | None = None) -> list[SearchEntry]:
        entries = self._projections(self.route(wanted))
        result = [item for item in entries if item.matches(wanted, since)]
        result.reverse()
        return result
