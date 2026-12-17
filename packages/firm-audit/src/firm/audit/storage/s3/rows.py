"""Uncached projections of the immutable journal for integrity and retention."""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from functools import cached_property
from typing import Any

from .codec import decode_row, projection
from .journal import EventRef
from .scope import Scope


@dataclass(frozen=True)
class SealInput:
    id: int
    row_mac: str | None


@dataclass(frozen=True)
class StoredEvent:
    """Original storage fields for the archive fingerprint and deletion guard."""

    id: int
    values: dict[str, Any]

    @property
    def created_at(self) -> datetime:
        return datetime.fromisoformat(self.values["created_at"])


class EventRows(Scope):
    """Read the actual event objects independently of the search index."""

    @cached_property
    def _coordinates(self) -> list[EventRef]:
        # Pin membership once per maintenance view. Re-reading every page
        # for every seal would turn a full verification into a quadratic scan.
        refs = []
        for batch in self.storage.journal.batches():
            self._renew()
            refs.extend(batch)
        return refs

    def _pages(self, low: int = 0, high: int | None = None) -> Iterator[list[EventRef]]:
        refs = self._coordinates
        start = bisect_right(refs, low, key=lambda ref: ref.id)
        end = len(refs) if high is None else bisect_right(refs, high, key=lambda ref: ref.id)
        for offset in range(start, end, 100):
            self._renew()
            yield refs[offset : min(end, offset + 100)]

    def iter_rows(self, low: int, high: int | None) -> Iterator[Any]:
        for refs in self._pages(low, high):
            for ref, body in self.storage.fetch_events(refs):
                yield projection(ref.id, ref.entry_id, body)

    def any_row(self) -> bool:
        return bool(self._coordinates)

    def any_row_between(self, low: int, high: int) -> bool:
        return next(self._pages(low, high), None) is not None

    def rows_at_or_below(self, floor: int, limit: int) -> list[int]:
        from itertools import islice

        return list(islice((r.id for page in self._pages(0, floor) for r in page), limit))

    def duplicate_entry_ids(self, limit: int) -> list[str]:
        seen: set[str] = set()
        duplicates: list[str] = []
        for ref in self._coordinates:
            if ref.entry_id in seen and ref.entry_id not in duplicates:
                duplicates.append(ref.entry_id)
                if len(duplicates) >= limit:
                    break
            seen.add(ref.entry_id)
        return duplicates

    def _rows(self, low: int = 0, high: int | None = None) -> Iterator[dict[str, Any]]:
        for refs in self._pages(low, high):
            yield from self.storage.iter_events(refs)

    def max_unsigned_settled_id(self, cutoff: datetime) -> int:
        return max(
            (
                row["id"]
                for row in self._rows()
                if row.get("row_mac") is None
                and datetime.fromisoformat(row["created_at"]) <= cutoff
            ),
            default=0,
        )

    def settled_rows_after(self, hwm: int, cutoff: datetime, limit: int) -> list[Any]:
        rows = []
        live: set[str] | None = None
        for refs in self.storage.journal.above(hwm):
            self._renew()
            if any(ref.etag is None for ref in refs):
                # Retired, or an interrupted prune left the body: then it still counts.
                if live is None:
                    live = {
                        key
                        for key, _ in self.store.iter_objects(self.layout.events, skip_empty=True)
                    }
                refs = [ref for ref in refs if ref.etag or self.layout.event(ref.entry_id) in live]
            for ref, body in self.storage.fetch_events(refs):
                if not body:  # removed or emptied: verification does not count it either
                    continue
                row = decode_row(body, ref)
                if row is not None and datetime.fromisoformat(row["created_at"]) > cutoff:
                    return rows
                rows.append(SealInput(ref.id, row.get("row_mac") if row else None))
                if len(rows) >= limit:
                    return rows
        return rows

    def _expired(self, cutoff: datetime, after: int = 0) -> Iterator[dict[str, Any]]:
        # Projection timestamps only exclude candidates. Confirm every victim from its body.
        from .catalog import directory

        journal = self.storage.journal
        tags = {
            journal._number(k): tag
            for k, tag in self.store.iter_objects(self.layout.batches, skip_empty=True)
        }
        summaries = directory(journal, tags)
        for n in reversed(tags):
            from .journal import page_number

            if n < page_number(after + 1):
                continue
            self._renew()
            summary = summaries.get(n)
            if summary and (
                not summary.count or datetime.fromisoformat(summary.earliest) >= cutoff
            ):
                continue
            refs, _ = journal._read(n)
            candidates = [
                ref
                for ref in refs
                if ref.id > after
                and (not ref.projection or datetime.fromisoformat(ref.projection[0]) < cutoff)
            ]
            unfinished = {ref.id for ref in refs if ref.unfinished}
            for row in self.storage.iter_events(candidates):
                if datetime.fromisoformat(row["created_at"]) < cutoff:
                    if row["id"] in unfinished:
                        unfinished.clear()  # retiring this row finishes its whole page
                    yield row
            if self.lease and unfinished and min(unfinished) > after:
                # An earlier prune died after its last body and before it recorded that.
                journal.finish_retirement(n, guard=self._renew)

    def has_expired(self, cutoff: datetime) -> bool:
        return next(self._expired(cutoff), None) is not None

    def count_rows(self, *, after: int, before: datetime, through: int | None = None) -> int:
        return sum(
            datetime.fromisoformat(row["created_at"]) < before for row in self._rows(after, through)
        )

    def rows_between(self, low: int, high: int) -> list[StoredEvent]:
        return [StoredEvent(row["id"], row) for row in self._rows(low, high)]

    def expired_ids(self, cutoff: datetime, limit: int) -> list[int]:
        return [row.id for row in self.expired_batch(cutoff, None, limit)]

    def expired_batch(
        self, cutoff: datetime, cursor: tuple[datetime, int] | None, limit: int
    ) -> list[StoredEvent]:
        found = []
        for row in self._expired(cutoff, cursor[1] if cursor else 0):
            self._expired_rows[row["id"]] = row
            found.append(StoredEvent(row["id"], row))
            if len(found) >= limit:
                break
        return found
