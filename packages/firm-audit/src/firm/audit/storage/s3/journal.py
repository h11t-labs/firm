"""Publish immutable event bodies by conditionally appending to bounded coordinate pages.

A ticket pins the earliest page a retry must inspect. Writers can only advance past a
full page, so simultaneous retries cannot win in two pages. No uncommitted coordinate
can later appear behind a seal. Readers never finish a writer's transaction.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Executor, wait
from dataclasses import dataclass, field
from itertools import chain, groupby, takewhile
from typing import Any, TypeVar

from ...._core.s3.objects import ObjectConflict, ObjectStore, Receipt, digest
from ...event_format import canonical
from ...prepared import PreparedEvent, decode_prepared
from ...serialization import link_pairs
from ..models import MAX_EVENT_BYTES
from .layout import Layout

_T = TypeVar("_T")
BATCH_SIZE = 256
# Even a full page of large projections fits the 16 MiB object limit.
_MAX_PROJECTION = 48 * 1024
_RETIRE_ATTEMPTS = 5
_FIELDS = ("action", "subject_type", "subject_id", "actor_type", "actor_id", "correlation_id")


def page_number(event_id: int) -> int:
    return (event_id - 1) // BATCH_SIZE


def project(row: dict[str, Any]) -> list[Any]:
    return [
        row["created_at"],
        *(row.get(name) for name in _FIELDS),
        [list(pair) for pair in link_pairs(row.get("context"))],
    ]


@dataclass(frozen=True, order=True)
class EventRef:
    id: int
    entry_id: str
    etag: str | None = field(default=None, compare=False)
    version: str | None = field(default=None, compare=False)
    projection: list[Any] | None = field(default=None, compare=False, repr=False)
    fingerprint: str | None = field(default=None, compare=False, repr=False)

    @property
    def unfinished(self) -> bool:
        """Pending removal. Readers follow the current body until it is fenced."""
        return self.etag is None and self.projection is not None

    def encode(self) -> list[Any]:
        return [self.id, self.entry_id, self.etag, self.version, self.projection, self.fingerprint]


@dataclass(frozen=True)
class Journal:
    store: ObjectStore
    layout: Layout
    pool: Executor
    log_id: str
    #: Receives failures of derived work that follows a committed event.
    report: Callable[[BaseException], None] = lambda exc: None

    def _page(self, number: int) -> str:
        # Newest first even for a single limited LIST.
        return f"{self.layout.batches}{10**20 - 1 - number:020d}.json"

    def _number(self, key: str) -> int:
        number = 10**20 - 1 - int(key.removeprefix(self.layout.batches).removesuffix(".json"))
        if number < 0 or self._page(number) != key:
            raise ObjectConflict("invalid S3 audit page key")
        return number

    def _head(self) -> tuple[int, str | None]:
        current = self.store.read_tagged(self.layout.head)
        if current is None:
            return -1, None
        return int(current[0]), current[1]

    def _advance(self, number: int) -> None:
        # A crash can leave this hint behind the published page, never ahead.
        while True:
            latest, tag = self._head()
            if latest >= number or self.store.swap(self.layout.head, canonical(number), etag=tag):
                return

    def _retired(self, number: int) -> str:
        return f"{self.layout.root}retired/{number:020d}.json"

    def _read(self, number: int) -> tuple[list[EventRef], str | None]:
        current = self.store.read_tagged(self._page(number))
        if current is None:
            return [], None
        if not current[0]:
            # Closed pages are moved only after every payload has been fenced.
            # Never mistake an evicted page for the next unused coordinate.
            archived = self.store.read_tagged(self._retired(number))
            if archived is None:
                raise ObjectConflict("missing retired S3 audit page")
            return [
                EventRef(ident, entry, None, version)
                for ident, entry, version in json.loads(archived[0])
            ], None
        body, tag = current
        items = json.loads(body)
        if not isinstance(items, list) or not 1 <= len(items) <= BATCH_SIZE:
            raise ObjectConflict("invalid S3 audit batch size")
        page = []
        previous = number * BATCH_SIZE
        for item in items:
            ref = EventRef(*item)
            if type(ref.id) is not int or ref.id <= previous or page_number(ref.id) != number:
                raise ObjectConflict("invalid S3 audit batch order")
            self.layout.event(ref.entry_id)
            page.append(ref)
            previous = ref.id
        return page, tag

    def replace(self, number: int, refs: Sequence[EventRef], tag: str | None) -> bool:
        return self.store.swap(self._page(number), canonical([r.encode() for r in refs]), etag=tag)

    def _ticket(self, entry: str, sha: str, start: int) -> int:
        key = self.layout.ticket(entry)
        data = canonical([start, sha])
        try:
            created = self.store.swap(key, data, etag=None)
        except TimeoutError:
            created = False
        if not created:
            start, existing = json.loads(self.store.read(key)[0])
            if existing != sha:
                raise ObjectConflict("different content for this audit entry")
        return start

    def _stage(
        self, operation: Callable[[str, bytes], _T], entries: list[str], bodies: list[bytes]
    ) -> list[_T]:
        """Drain in-flight writes before fallback or returning an uncertain outcome."""
        results = []
        for start in range(0, len(entries), 16):
            pending = []
            try:
                for index in range(start, min(start + 16, len(entries))):
                    pending.append(self.pool.submit(operation, entries[index], bodies[index]))
            finally:
                wait(pending)
            results.extend(future.result() for future in pending)
        return results

    def _upload(self, entry: str, body: bytes) -> tuple[Receipt, str] | None:
        key = self.layout.event(entry)
        try:
            receipt = self.store.put(key, body)
        except ObjectConflict:
            # A concurrent replay can already have committed and pruned this entry.
            return None
        current = self.store.read_tagged(key)
        if current is None or current[0] != body:
            return None
        return receipt, current[1]

    def append_group(self, events: Sequence[PreparedEvent]) -> list[Receipt] | None:
        """Publish fresh entries in one v1 page CAS. Return None for individual replay."""
        from ...archive.store import fingerprint, row_entry

        bodies = [event.body.encode() for event in events]
        if any(len(body) > MAX_EVENT_BYTES for body in bodies):
            raise ValueError("S3 audit event exceeds the archivable size limit")
        fields = [decode_prepared(event) for event in events]
        entries = [item["entry_id"] for item in fields]
        if len(set(entries)) != len(entries):
            raise ValueError("duplicate batch entry")
        latest, _ = self._head()
        number = max(latest, 0)

        # Pin every entry before observing the page, including racing individual retries.
        def pin(entry: str, body: bytes, start: int = number) -> int:
            return self._ticket(entry, digest(body), start)

        if any(start != number for start in self._stage(pin, entries, bodies)):
            return None
        page, tag = self._read(number)
        if not page and number <= latest:
            raise ObjectConflict("missing published S3 audit page")
        seen = set(entries)
        if seen.intersection(r.entry_id for r in page):
            return None
        if page and page[-1].id == (number + 1) * BATCH_SIZE:
            # The predecessor is sealed for append. All tickets still point at it.
            number += 1
            page, tag = self._read(number)
            if seen.intersection(r.entry_id for r in page):
                return None
        last = page[-1].id if page else number * BATCH_SIZE
        end = (number + 1) * BATCH_SIZE
        if last + len(events) > end:
            return None
        receipts = []
        routes: set[str] = set()
        uploads = self._stage(self._upload, entries, bodies)
        for ident, (item, uploaded) in enumerate(zip(fields, uploads, strict=True), last + 1):
            if uploaded is None:
                return None
            receipt, etag = uploaded
            entry = item["entry_id"]
            projection = project(item)
            routes.update(self.routes(projection))
            if len(canonical(projection)) > _MAX_PROJECTION:
                projection = []
            token = fingerprint(row_entry("s3", self.log_id, {**item, "id": ident}))
            page.append(EventRef(ident, entry, etag, receipt.version_id, projection, token))
            receipts.append(receipt)
        self.publish_routes(number, routes)
        if not self.replace(number, page, tag):
            return None
        if number > latest:
            self._advance(number)
        if page[-1].id == end:
            self._index_full_page(number)
        return receipts

    def append(self, prepared: PreparedEvent, *, restore_id: int | None = None) -> Receipt:
        if len(prepared.body.encode()) > MAX_EVENT_BYTES:
            raise ValueError("S3 audit event exceeds the archivable size limit")
        fields = decode_prepared(prepared)
        entry = fields["entry_id"]
        key = self.layout.event(entry)
        body = prepared.body.encode()
        sha = digest(body)
        latest, _ = self._head()
        initial = max(latest, 0) if restore_id is None else page_number(restore_id)
        number = self._ticket(entry, sha, initial)
        projection = project(fields)
        routes = self.routes(projection)
        if len(canonical(projection)) > _MAX_PROJECTION:
            projection = []
        routed = None
        receipt = None
        etag = None
        collisions = 0
        while True:
            page, tag = self._read(number)
            if not page and number <= latest:
                raise ObjectConflict("missing published S3 audit page")
            for ref in page:
                if ref.entry_id == entry:
                    if restore_id is not None and ref.id != restore_id:
                        raise ObjectConflict("archive contains duplicate entry ids")
                    # An already retired write also succeeded. Never PUT its bytes again.
                    if number > latest:
                        self._advance(number)
                    return Receipt(key, sha, ref.version)
            last = page[-1].id if page else number * BATCH_SIZE
            if last == (number + 1) * BATCH_SIZE:
                number += 1
                continue
            ident = last + 1 if restore_id is None else restore_id
            if ident <= last or page_number(ident) != number:
                raise ObjectConflict("restore requires an unused target")
            if receipt is None:
                try:
                    receipt = self.store.put(key, body)
                except ObjectConflict:
                    # A concurrent replay can finish and retire while this writer stalls.
                    winner = self.locate(entry)
                    if winner is not None and winner.etag is None:
                        return Receipt(key, sha, winner.version)
                    raise
                current = self.store.read_tagged(key)
                if current is None or current[0] != body:
                    winner = self.locate(entry)
                    if winner is not None and winner.etag is None:
                        return Receipt(key, sha, winner.version)
                    raise ObjectConflict("event changed before publication")
                etag = current[1]
            if routed != number:
                self.publish_routes(number, routes)
                routed = number
            from ...archive.store import fingerprint, row_entry

            # Query hint only. Retention always fingerprints the actual body.
            token = fingerprint(row_entry("s3", self.log_id, {**fields, "id": ident}))
            page.append(EventRef(ident, entry, etag, receipt.version_id, projection, token))
            if self.replace(number, page, tag):
                if number > latest:
                    self._advance(number)
                if ident == (number + 1) * BATCH_SIZE:
                    self._index_full_page(number)
                return receipt
            import random
            import time

            collisions += 1
            if collisions >= 64:
                raise TimeoutError("S3 page contention")
            time.sleep(random.uniform(0, min(0.1, 0.001 * 2 ** min(collisions, 7))))

    def _index_full_page(self, number: int) -> None:
        """Publish the summary and postings of the page this writer just filled.

        Only one writer wins the last slot, so others roll over without repeating this work.
        It also covers the previous page if that page's writer died here. The event itself is
        committed and readers load an uncovered page directly, so a failure is only reported.
        """
        from .catalog import close_page, directory

        try:
            pages = {n: self._read(n) for n in (number, number - 1) if n >= 0}
            covered = directory(self, {n: tag for n, (_, tag) in pages.items()})
            for n, (page, tag) in pages.items():
                if tag and n not in covered:
                    close_page(self, n, page, tag)
        except Exception as exc:
            self.report(exc)

    def route(self, kind: str, *parts: str) -> str:
        token = digest(canonical([kind, *parts]))
        return f"{self.layout.root}targets/{token}/"

    def routes(self, values: list[Any]) -> set[str]:
        _, _, subject, subject_id, actor, actor_id, correlation, links = values
        routes = {self.route("object", kind, ident) for kind, ident in links}
        if subject and subject_id:
            routes.add(self.route("object", subject, subject_id))
            routes.add(self.route("subject", subject, subject_id))
        if actor and actor_id:
            routes.add(self.route("actor", actor, actor_id))
        if correlation:
            routes.add(self.route("correlation", correlation))
        return routes

    def publish_routes(self, number: int, prefixes: set[str]) -> None:
        # A losing writer can leave an extra candidate page. Readers always check
        # exact fields, and a successful commit already has every route in place.
        for prefix in prefixes:
            suffix = self._page(number).removeprefix(self.layout.batches)
            self.store.ensure_marker(prefix + suffix)

    def visible(self, ref: EventRef) -> EventRef:
        """Only a zero-byte fence commits deletion. Never persist this read view."""
        if ref.unfinished:
            current = self.store.read_tagged(self.layout.event(ref.entry_id))
            if current is None:
                raise ObjectConflict("missing event during interrupted prune")
            if current[0]:
                return EventRef(ref.id, ref.entry_id, current[1], ref.version)
        return ref

    def lookup(self, ident: int) -> EventRef | None:
        if ident <= 0:
            return None
        page, _ = self._read(page_number(ident))
        return next((self.visible(ref) for ref in page if ref.id == ident), None)

    def locate(self, entry: str) -> EventRef | None:
        try:
            number, _ = json.loads(self.store.read(self.layout.ticket(entry))[0])
        except FileNotFoundError:
            return None
        while True:
            page, _ = self._read(number)
            for ref in page:
                if ref.entry_id == entry:
                    return self.visible(ref)
            if not page or page[-1].id < (number + 1) * BATCH_SIZE:
                return None
            number += 1

    def _numbers(self, *, include_retired: bool = False) -> Iterator[int]:
        previous = None
        for key, _ in self.store.iter_objects(self.layout.batches, skip_empty=not include_retired):
            number = self._number(key)
            if previous is not None and number != previous - 1:
                self._check_gap(previous, number)
            yield number
            previous = number
        if previous:
            self._check_gap(previous, -1)

    def _check_gap(self, higher: int, lower: int) -> None:
        # A restored hole can be adjacent to any number of compacted pages.
        # Walk the retired coordinates and require a restore marker for each
        # remaining interval, including a possible gap at the start of the stream.
        def check_interval(top: int, bottom: int) -> None:
            if top > bottom + 1 and not self.store.exists(
                f"{self.layout.root}restore-gaps/{top}-{bottom}"
            ):
                raise ObjectConflict("discontinuous S3 audit page sequence")

        previous = lower
        prefix = self.layout.root + "retired/"
        for key in self.store.iter_keys(prefix, after=self._retired(lower) if lower >= 0 else ""):
            if key >= self._retired(higher):
                break
            number = int(key.removeprefix(prefix).removesuffix(".json"))
            if key != self._retired(number) or number <= previous:
                raise ObjectConflict("invalid retired S3 audit page")
            check_interval(number, previous)
            previous = number
        check_interval(higher, previous)

    def _targets(self, route: str) -> Iterator[int]:
        for key in self.store.iter_keys(route):
            if "~" not in key.removeprefix(route):
                yield self._number(self.layout.batches + key.removeprefix(route))

    def newest(self, route: str | None = None) -> Iterator[list[EventRef]]:
        for number in self._targets(route) if route else self._numbers():
            page, _ = self._read(number)
            if not page and not route:
                raise ObjectConflict("missing S3 audit page")
            yield [ref for ref in map(self.visible, reversed(page)) if ref.etag is not None]

    def _older_pages(self, numbers: list[int]) -> Iterator[list[EventRef]]:
        # Bound both pending futures and decoded pages, even on Python without
        # Executor.map(buffersize=...). Always deliver pages in coordinate order.
        for start in range(0, len(numbers), 8):
            for page, _ in self.pool.map(self._read, numbers[start : start + 8]):
                yield page

    def batches(self, route: str | None = None) -> Iterator[list[EventRef]]:
        # Pin the mutable tail *before* listing live bodies. Otherwise a late writer
        # whose ULID sorts behind a LIST cursor could land inside a new seal.
        if route is None:
            numbers = list(self._numbers(include_retired=True))
            numbers.reverse()
        else:
            numbers = list(self._targets(route))
            numbers.reverse()
        if not numbers:
            return
        tail, _ = self._read(numbers[-1])
        live = dict(self.store.iter_objects(self.layout.events, skip_empty=True))
        for page in chain(self._older_pages(numbers[:-1]), (tail,)):
            if not page:
                if route:
                    continue
                raise ObjectConflict("missing S3 audit page")
            batch = []
            for ref in page:
                event = self.layout.event(ref.entry_id)
                if event in live:
                    if ref.unfinished or (ref.etag and ref.etag != live[event]):
                        ref = EventRef(ref.id, ref.entry_id, live[event], ref.version)
                    batch.append(ref)
            yield batch

    def above(self, after: int) -> Iterator[list[EventRef]]:
        """Coordinates with an id above ``after``, oldest first, from the pages that hold them.

        Unlike :meth:`batches` this does not check which bodies are live: that takes a LIST of
        the whole stream. A caller that reads each body finds out by itself, and reads it after
        its coordinate, so a late writer can only add higher ids than the ones seen here.
        """
        first = page_number(after + 1)
        numbers = list(takewhile(lambda number: number >= first, self._numbers()))
        numbers.reverse()
        for page in self._older_pages(numbers):
            if not page:
                raise ObjectConflict("missing S3 audit page")
            yield [self.visible(ref) for ref in page if ref.id > after]

    def entries(self, after: int = 0) -> Iterator[EventRef]:
        for batch in self.batches():
            yield from (ref for ref in batch if ref.id > after)

    def retire(self, refs: Sequence[EventRef], *, guard: Callable[[], None] | None = None) -> None:
        """Remove search fields first. Interrupted deletes can still read original bodies.

        Only explicitly authorized victims may be emptied. Unfinished markers
        on neighbours are hints for later eligibility checks.
        """
        for number, group in groupby(sorted(refs), lambda ref: page_number(ref.id)):
            victims = {r.id: r.entry_id for r in group}
            while True:
                page, tag = self._read(number)
                if not victims.items() <= {(ref.id, ref.entry_id) for ref in page}:
                    raise ObjectConflict("audit coordinates changed during pruning")
                updated = [
                    EventRef(r.id, r.entry_id, None, r.version, []) if r.id in victims else r
                    for r in page
                ]
                if guard:
                    guard()
                if self.replace(number, updated, tag):
                    break
            # A zero-byte current object fences an already in-flight If-None-Match
            # from resurrecting a retired payload, even after the pruning pod exits.
            emptied = set()
            for ref in page:
                if ref.id in victims:
                    if guard:
                        guard()
                    self._empty(ref)
                    emptied.add(ref.id)
            self._settle(number, emptied, guard)
            if tag:
                self._compact(number, page, tag, guard)

    def settle_empty(
        self, number: int, refs: Sequence[EventRef], guard: Callable[[], None]
    ) -> None:
        """Only finalize existing zero-byte fences. Index state never authorizes deletion."""
        emptied = set()
        for ref in refs:
            if ref.unfinished:
                current = self.store.read_tagged(self.layout.event(ref.entry_id))
                if current is not None and current[0] == b"":
                    emptied.add(ref.id)
        if emptied:
            self._settle(number, emptied, guard)

    def _settle(
        self, number: int, emptied: set[int], guard: Callable[[], None] | None = None
    ) -> None:
        """Record that these bodies are gone. Writers may append to the same page meanwhile."""
        while True:
            if guard:
                guard()
            page, tag = self._read(number)
            if not any(ref.unfinished and ref.id in emptied for ref in page):
                return
            settled = [
                EventRef(r.id, r.entry_id, None, r.version)
                if r.unfinished and r.id in emptied
                else r
                for r in page
            ]
            if self.replace(number, settled, tag):
                return

    def _compact(
        self, number: int, before: list[EventRef], tag: str, guard: Callable[[], None] | None
    ) -> None:
        """Keep retry coordinates outside the active index and discard obsolete postings."""
        from .catalog import close_page, segment

        current, current_tag = self._read(number)
        if not current_tag:
            return
        closed = current[-1].id == (number + 1) * BATCH_SIZE
        empty = closed and all(r.etag is None and not r.unfinished for r in current)
        if guard:
            guard()
        if empty and self._head()[0] > number:
            close_page(self, number, current, current_tag)
            self.store.put(
                self._retired(number), canonical([[r.id, r.entry_id, r.version] for r in current])
            )
            # Never free the key. A writer may have paused before its initial
            # If-None-Match and otherwise republish this page below the floor.
            self.store.swap(self._page(number), b"", etag=current_tag)
        elif closed:
            close_page(self, number, current, current_tag)
        obsolete = segment(self, number, before, tag)
        if obsolete and current_tag != tag:
            self.store.delete_keys(obsolete[1])
        if closed:
            old = set().union(*(self.routes(r.projection) for r in before if r.projection))
            live = set().union(*(self.routes(r.projection) for r in current if r.projection))
            if not any(r.etag and not r.projection for r in current):
                suffix = self._page(number).split("/")[-1]
                self.store.delete_keys(prefix + suffix for prefix in old - live)

    def _empty(self, ref: EventRef) -> None:
        """Replace one retired body, whatever bytes it holds by now.

        Expiry or a verified range already authorized this, and a signed floor may be on
        record. Refusing different bytes here would stall every later maintenance scope.
        """
        key = self.layout.event(ref.entry_id)
        expected = ref.etag
        for _ in range(_RETIRE_ATTEMPTS):
            if expected is None:
                current = self.store.read_tagged(key)
                if current is None or not current[0]:
                    return
                expected = current[1]
            if self.store.swap(key, b"", etag=expected):
                return
            expected = None
        raise ObjectConflict(f"audit event {ref.id} ({ref.entry_id}) keeps changing during pruning")
