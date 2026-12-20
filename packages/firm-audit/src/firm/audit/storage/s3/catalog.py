"""Derived, ETag-bound page summaries and exact per-target postings.

The writer that fills a page closes it. A changed or uncovered page is always
read directly. A reader pins the directory once per request. No writer lock is
needed for a projection rebuild, since only matching ETags are admissible.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime
from functools import cached_property
from typing import TYPE_CHECKING, Any

from ...._core.s3.objects import ObjectConflict, digest
from ...event_format import canonical
from .journal import EventRef, Journal

if TYPE_CHECKING:
    from .indexes import Index, SearchEntry

# One shard covers just over a million ids. Bound size for high-cardinality actions.
_WIDTH = 4096
_MAX_SUMMARY = 3000


@dataclass(frozen=True)
class Summary:
    tag: str
    earliest: str
    latest: str
    actions: dict[str, int]

    @property
    def count(self) -> int:
        return sum(self.actions.values())

    def encode(self) -> list[Any]:
        return [self.tag, self.earliest, self.latest, self.actions]


def summarize(tag: str, values: list[list[Any]]) -> Summary:
    dates = [v[0] for v in values]
    return Summary(
        tag, min(dates, default=""), max(dates, default=""), dict(Counter(v[1] for v in values))
    )


def _key(journal: Journal, shard: int) -> str:
    return f"{journal.layout.root}catalog/{shard:012}.json"


def _token(tag: str) -> str:
    return digest(tag.encode())[:32]


def _marker(journal: Journal, number: int, tag: str, refs: list[EventRef]) -> str:
    # IDs stored in the key let LIST serve sparse histories directly. Dense
    # targets need only a count and one GET for the matching page.
    suffix = journal._page(number).split("/")[-1]
    direct = (
        ",".join(f"{r.id}-{r.entry_id}-{(r.projection or [None])[0]}" for r in refs)
        if len(refs) <= 10
        else ""
    )
    base = f"{suffix}~{_token(tag)}~{len(refs)}~"
    # Filesystem-backed S3 servers can limit each path component to 255 bytes.
    # An empty payload keeps the exact count and tells readers to fetch the page.
    marker = base + direct
    return marker if len(marker.encode()) <= 255 else base


def close_page(journal: Journal, number: int, page: Sequence[EventRef], tag: str) -> None:
    """Compact one published page. A failed close can be repeated after restart."""
    key = _key(journal, number // _WIDTH)
    result = segment(journal, number, page, tag)
    if not result:
        return
    summary, markers = result
    for start in range(0, len(markers), 32):
        list(journal.pool.map(journal.store.ensure_marker, markers[start : start + 32]))
    for _ in range(10):
        current = journal.store.read_tagged(key)
        items = json.loads(current[0]) if current else {}
        if items.get(str(number)) == summary:
            return
        items[str(number)] = summary
        if journal.store.swap(key, canonical(items), etag=current[1] if current else None):
            return
    raise ObjectConflict("S3 catalog update contention")


def segment(
    journal: Journal, number: int, page: Sequence[EventRef], tag: str
) -> tuple[list[Any], list[str]] | None:
    """Build the same closed-page index on rollover, repair and bulk import."""
    live = [r for r in page if r.etag]
    # Retention skips pages by their summary, so a page with bodies left to remove has none.
    if any(r.unfinished for r in page) or any(not r.projection for r in live):
        return
    summary = summarize(tag, [r.projection for r in live if r.projection]).encode()
    if len(canonical(summary)) > _MAX_SUMMARY:
        return
    postings: dict[str, list[EventRef]] = defaultdict(list)
    for r in live:
        for route in journal.routes(r.projection or []):
            postings[route].append(r)
    markers = [prefix + _marker(journal, number, tag, refs) for prefix, refs in postings.items()]
    return summary, markers


def directory(journal: Journal, tags: dict[int, str | None]) -> dict[int, Summary]:
    result = {}
    for shard in {n // _WIDTH for n in tags}:
        current = journal.store.read_tagged(_key(journal, shard))
        if current:
            for n, data in json.loads(current[0]).items():
                if data[0] and data[0] == tags.get(int(n)):
                    result[int(n)] = Summary(*data)
    return result


@dataclass(frozen=True)
class Posting:
    count: int
    direct: list[EventRef]


def postings(
    journal: Journal, route: str, tags: dict[int, str | None]
) -> dict[int, Posting | None]:
    result: dict[int, Posting | None] = {}
    for key in journal.store.iter_keys(route):
        suffix, *parts = key.removeprefix(route).split("~")
        n = journal._number(journal.layout.batches + suffix)
        if n not in tags:
            continue
        result.setdefault(n, None)
        if parts and parts[0] == _token(tags[n] or ""):
            _, count, direct = parts
            refs = []
            for item in direct.split(",") if direct else []:
                ident, entry, stamp = item.split("-", 2)
                journal.layout.event(entry)
                refs.append(EventRef(int(ident), entry, projection=[stamp]))
            result[n] = Posting(int(count), refs)
    return result


class Catalog:
    """Small request-local directory, plus only the pages needed for the result."""

    def __init__(self, index: Index) -> None:
        self.index = index
        self.journal = index.storage.journal
        self.tags = {
            self.journal._number(k): t
            for k, t in self.journal.store.iter_objects(
                self.journal.layout.batches, skip_empty=True
            )
        }
        self.pages: dict[int, list[SearchEntry]] = {}
        self.routes: dict[str, dict[int, Posting | None]] = {}
        self.summary = directory(self.journal, self.tags) if len(self.tags) > 1 else {}
        if list(self.tags) == [0]:
            for batch in self.journal.batches():
                for entry in index._decode([r for r in batch if r.etag]):
                    self.pages.setdefault(self.journal_number(entry.ref), []).append(entry)
            for n in self.tags:
                self.pages.setdefault(n, [])
        for n in self.tags:
            if n not in self.summary:
                entries = self.page(n)
                dates = [e.created_at.isoformat() for e in entries]
                self.summary[n] = Summary(
                    "",
                    min(dates, default=""),
                    max(dates, default=""),
                    dict(Counter(e.action for e in entries)),
                )

    @staticmethod
    def journal_number(ref: EventRef) -> int:
        from .journal import page_number

        return page_number(ref.id)

    def page(self, n: int) -> list[SearchEntry]:
        if n in self.pages:
            return self.pages[n]
        refs, tag = self.journal._read(n)
        if tag != self.tags[n] and n in self.summary:
            raise ObjectConflict("S3 page changed during query")
        items = list(self.index._decode([r for r in map(self.journal.visible, refs) if r.etag]))
        if len(self.pages) < 4:
            self.pages[n] = items
        return items

    def stats(self) -> dict[str, Any]:
        latest = max((s.latest for s in self.summary.values()), default="")
        return {
            "events": sum(s.count for s in self.summary.values()),
            "actions": len({k for s in self.summary.values() for k in s.actions}),
            "last_event_at": datetime.fromisoformat(latest) if latest else None,
        }

    @cached_property
    def _acked(self) -> set[str]:
        prefix = self.journal.layout.archive_acked
        return {key.removeprefix(prefix) for key in self.journal.store.iter_keys(prefix)}

    @cached_property
    def _event_tags(self) -> set[bytes]:
        # Keep a compact token per object instead of retaining a million key strings.
        return {
            bytes.fromhex(digest(canonical([key, tag])))[:16]
            for key, tag in self.journal.store.iter_objects(
                self.journal.layout.events, skip_empty=True
            )
            if tag
        }

    def _span(self, n: int, since: datetime | None, until: datetime | None) -> str:
        """Where page ``n`` lies against ``[since, until)`` by its summary: ``"in"`` (every event
        inside, so its summary counts are exact), ``"out"`` (none inside) or ``"edge"``."""
        if since is None and until is None:
            return "in"
        summary = self.summary[n]
        if not summary.count:
            return "out"
        earliest = datetime.fromisoformat(summary.earliest)
        latest = datetime.fromisoformat(summary.latest)
        if (since is not None and latest < since) or (until is not None and earliest >= until):
            return "out"
        if (since is None or earliest >= since) and (until is None or latest < until):
            return "in"
        return "edge"

    def _matches(
        self,
        n: int,
        wanted: dict[str, str],
        archived: bool | None,
        since: datetime | None = None,
        until: datetime | None = None,
    ) -> Iterator[SearchEntry]:
        from .indexes import SearchEntry

        entries = [entry for entry in self.page(n) if entry.matches(wanted, since, until)]
        if archived is None or not entries:
            yield from entries
            return
        storage = self.index.storage
        with storage.connect() as view:
            members = view._members(entries[0].ref.id - 1, entries[-1].ref.id)
            # LIST supplies current object tags. Only changed or unindexed
            # members need a body read to check their exact fingerprint.
            fallback = []
            for entry in entries:
                ref = entry.ref
                member = members.get(ref.id)
                if member and member[1] in self._acked:
                    key = self.journal.layout.event(ref.entry_id)
                    token = bytes.fromhex(digest(canonical([key, ref.etag])))[:16]
                    if not ref.fingerprint or token not in self._event_tags:
                        fallback.append(ref)
                        continue
                    if (ref.fingerprint == member[0]) == archived:
                        yield entry
                elif not archived:
                    yield entry
            if fallback:
                rows = storage.rows(fallback)
                confirmed = view.archived_page(rows)
                present = {
                    row["id"] for row in rows if SearchEntry.matches_row(row, wanted, since, until)
                }
                yield from (
                    entry
                    for entry in entries
                    if entry.ref.id in present and (entry.ref.id in confirmed) == archived
                )

    def candidates(
        self,
        wanted: dict[str, str],
        archived: bool | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
    ) -> Iterator[tuple[int, Posting | None]]:
        route = self.index.route(wanted)
        selected = None
        if route and list(self.tags) != [0]:
            if route not in self.routes:
                self.routes[route] = postings(self.journal, route, self.tags)
            selected = self.routes[route]
        for n in self.tags:
            summary = self.summary[n]
            if not summary.count or (
                "action" in wanted and wanted["action"] not in summary.actions
            ):
                continue
            if selected is not None and n not in selected:
                continue
            if self._span(n, since, until) == "out":
                continue
            yield n, selected.get(n) if selected and archived is None else None

    def count(
        self,
        wanted: dict[str, str],
        *,
        archived: bool | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
    ) -> int:
        """Matching events. A time range reads only the pages that straddle one of its edges;
        pages wholly inside it count from their summaries or postings, as without a range."""
        if archived is not None and not self._acked:
            return 0 if archived else self.count(wanted, since=since, until=until)
        ranged = since is not None or until is not None
        if not ranged and archived is None and not wanted:
            return sum(s.count for s in self.summary.values())
        if not ranged and archived is None and set(wanted) == {"action"}:
            return sum(s.actions.get(wanted["action"], 0) for s in self.summary.values())
        total = 0
        for n, posting in self.candidates(wanted, archived, since, until):
            inside = self._span(n, since, until) == "in"
            if ranged and inside and archived is None and set(wanted) <= {"action"}:
                summary = self.summary[n]
                total += summary.actions.get(wanted["action"], 0) if wanted else summary.count
            elif inside and posting and self.index.exact(wanted):
                total += posting.count
            else:
                total += sum(1 for _ in self._matches(n, wanted, archived, since, until))
        return total

    def select(
        self,
        wanted: dict[str, str],
        sort: str,
        desc: bool,
        offset: int,
        limit: int,
        *,
        archived: bool | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
    ) -> list[EventRef]:
        # Visit pages by their best possible value, including late outbox events.
        # Keep the SQL tie-break (descending id) even for ascending time.
        if archived is not None and not self._acked:
            if archived:
                return []
            archived = None
        selected = dict(self.candidates(wanted, archived, since, until))
        pages = list(selected)
        if sort == "created_at":
            pages.sort(
                key=lambda n: self.summary[n].latest if desc else self.summary[n].earliest,
                reverse=desc,
            )
        elif sort == "id":
            pages.sort(reverse=desc)
        best: list[SearchEntry] = []
        size = limit + offset
        for n in pages:
            if len(best) == size:
                if sort == "id":
                    break
                if sort == "created_at":
                    bound = datetime.fromisoformat(
                        self.summary[n].latest if desc else self.summary[n].earliest
                    )
                    last = best[-1]
                    if (bound < last.created_at if desc else bound > last.created_at) or (
                        bound == last.created_at and n < self.journal_number(last.ref)
                    ):
                        break
            posting = selected[n]
            if (
                posting
                and posting.direct
                and self.index.exact(wanted)
                and sort in {"id", "created_at"}
            ):
                from .indexes import SearchEntry

                for ref in posting.direct:
                    assert ref.projection
                    entry = SearchEntry.decode(
                        ref, [ref.projection[0], "", None, None, None, None, None, []]
                    )
                    if entry.matches({}, since, until):
                        best.append(entry)
            else:
                best.extend(self._matches(n, wanted, archived, since, until))
            best.sort(key=lambda e: e.ref.id, reverse=True)
            best.sort(key=lambda e: e.sort_key(sort), reverse=desc)
            del best[size:]
        return [e.ref for e in best[offset:]]
