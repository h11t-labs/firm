"""S3 adapter for immutable journal events, sealing, archival and retention."""

from __future__ import annotations

import json
from collections.abc import Generator, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime
from threading import Lock, RLock
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from ...._core.s3 import warn_alpha
from ...._core.s3.admission import Publisher
from ...._core.s3.lease import Lease
from ...._core.s3.objects import ObjectStore, Receipt, digest, error_code
from ...event_format import canonical, uuid_text
from ...prepared import (
    PreparedEvent,
    UnknownEventOutcome,
    freeze_values,
)
from .. import StorageBusy
from .codec import _when, decode_row, jsonable, row_dict
from .indexes import Index, SearchEntry
from .journal import EventRef, Journal
from .layout import Layout
from .retention import PruneBlocked, Pruning

if TYPE_CHECKING:
    from ...verify import SealRecord, Verifier


class S3View(Pruning):
    """Operations sharing one stream and lease."""

    def status_prior(self) -> Any:
        status = self.storage.status()
        if status is None:
            return None
        return SimpleNamespace(
            last_full_coverage_at=_when(status.get("last_full_coverage_at")),
            sealing_observed=bool(status.get("sealing_observed")),
        )


def _naive(value: datetime | None) -> datetime | None:
    if value is None or value.tzinfo is None:
        return value
    return value.astimezone(UTC).replace(tzinfo=None)


_STATUS_ATTEMPTS = 50


class S3Storage(Publisher):
    """One stream's objects behind the storage seam, plus the event write path."""

    sql = False
    requires_entry_id = True

    def __init__(
        self,
        bucket: ObjectStore | str,
        log_id: str | None = None,
        *,
        stream: str | None = None,
        prefix: str = "firm-audit",
        region: str | None = None,
        endpoint_url: str | None = None,
        client: Any = None,
        max_publishers: int | None = None,
        workers: int = 16,
        lease_ttl: float = 300.0,
        lease_wait: float = 5.0,
    ) -> None:
        super().__init__(max_publishers)
        self.verifier: Verifier | None = None
        self._closed = False
        # Single and grouped writes share one conditional publication point.
        # Admit first so callers waiting on this instance count toward the limit.
        self._append_lock = RLock()
        self._batch_lock = Lock()
        self._batch_counts = {"active": 0, "grouped": 0, "fallback": 0, "errors": 0}
        if log_id is not None and stream is not None:
            raise ValueError("pass either log_id or stream, not both")
        identifier = log_id if log_id is not None else stream
        if identifier is None:
            raise ValueError("S3Storage requires a log_id")
        self.log_id = uuid_text(identifier)
        warn_alpha()
        self.store = (
            bucket
            if isinstance(bucket, ObjectStore)
            else ObjectStore(
                bucket,
                prefix=prefix,
                region=region,
                endpoint_url=endpoint_url,
                client=client,
            )
        )
        self.layout = Layout(f"{self.store.prefix}logs/v1/{self.log_id}/")
        self.outbox_destination = digest(
            canonical([self.store.endpoint_url, self.store.bucket, self.layout.root])
        )
        self._pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="firm-audit-s3")
        self.journal = Journal(self.store, self.layout, self._pool, self.log_id, self._report)
        self.index = Index(self)
        #: Parsed seal objects by key with their ETag, for the sealer (see known_seal_records).
        self.seen_seals: dict[str, tuple[str, SealRecord, list[str]]] = {}
        self.lease_ttl = lease_ttl
        self.lease_wait = lease_wait

    @property
    def stream(self) -> str:
        """Identity used by the shared archive and outbox protocols."""
        return self.log_id

    def bind_verifier(self, verifier: Verifier) -> None:
        self.verifier = verifier

    def _report(self, exc: BaseException) -> None:
        if self.verifier is not None:
            self.verifier.audit.on_error(exc)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._pool.shutdown(wait=True)
        self.store.close()

    # -- concurrency scopes ------------------------------------------------------------------------

    @contextmanager
    def _maintenance(self, *, judging: bool = False) -> Generator[S3View, None, None]:
        lease = Lease(self.store, self.layout.lease, ttl=self.lease_ttl)
        lease.acquire(self.lease_ttl if judging else self.lease_wait)
        try:
            view = S3View(self, lease)
            try:
                view.complete_pending_prune()
            except PruneBlocked:
                if not judging:  # verification has to name the record that blocks it
                    raise
            # Start a fresh read view after recovery may have retired a prefix.
            yield S3View(self, lease)
        finally:
            lease.release()

    @contextmanager
    def snapshot(self, *, write: bool = False) -> Generator[S3View, None, None]:
        # Verification (the read snapshot) waits out a whole lease rather than fail: sealing and
        # retention skip a busy round instead (see Sealer/Retention), so verify gets its turn.
        with self._maintenance(judging=not write) as view:
            yield view

    @contextmanager
    def claim(self) -> Generator[S3View, None, None]:
        with self._maintenance() as view:
            yield view

    @contextmanager
    def connect(self) -> Generator[S3View, None, None]:
        yield S3View(self, None)

    # -- object helpers ----------------------------------------------------------------------------

    def fetch(self, keys: Sequence[str]) -> list[tuple[str, bytes | None]]:
        """Read many objects concurrently, in order; a missing object reads as ``None``."""

        def one(key: str) -> tuple[str, bytes | None]:
            try:
                return key, self.store.read(key)[0]
            except FileNotFoundError:
                return key, None

        return list(self._pool.map(one, keys))

    def fetch_tagged(self, keys: Sequence[str]) -> list[tuple[str, bytes] | tuple[None, None]]:
        """Read many objects concurrently with the ETag of the bytes read, in order."""

        def one(key: str) -> tuple[str, bytes] | tuple[None, None]:
            current = self.store.read_tagged(key)
            return (None, None) if current is None else (current[1], current[0])

        return list(self._pool.map(one, keys))

    def _create_all(self, keys: Sequence[str], body: bytes = b"") -> None:
        def one(key: str) -> None:
            self.store.put(key, body)

        list(self._pool.map(one, keys))

    def delete_events(self, rows: Sequence[dict[str, Any]]) -> None:
        self.journal.retire([EventRef(row["id"], row["entry_id"]) for row in rows])

    def refresh_index(self) -> int:
        """Build missing S3 search projections and return the number of pages published."""
        return self.index.refresh()

    # -- verify status -----------------------------------------------------------------------------

    def status(self) -> dict[str, Any] | None:
        current = self.store.read_tagged(self.layout.status)
        if current is None:
            return None
        try:
            value = json.loads(current[0])
        except ValueError:
            return None
        return value if isinstance(value, dict) else None

    def acknowledge_archive_batch(self, batch_id: str, receipt: str) -> None:
        # Serialize the transition with recovery and pruning. A stale exporter
        # may confirm the same receipt but cannot replace a different one.
        with self.claim() as view:
            key = self.layout.archive_batch(batch_id)
            self.store.put(key, canonical({"id": batch_id, "receipt": receipt}))
            view.finish_acknowledgement(batch_id)

    def archive_status(self) -> dict[str, int]:
        catalog = self.index.catalog()
        total = catalog.count({})
        archived = catalog.count({}, archived=True)
        pending = sum(1 for _ in self.store.iter_keys(self.layout.archive_pending))
        return {
            "events": total,
            "unarchived": total - archived,
            "pending_batches": pending,
        }

    def prior_sealing_observed(self) -> bool:
        status = self.status()
        return bool(status and status.get("sealing_observed"))

    def upsert_status(self, values: dict[str, Any]) -> None:
        for _ in range(_STATUS_ATTEMPTS):
            current = self.store.read_tagged(self.layout.status)
            base: dict[str, Any] = {}
            if current is not None:
                try:
                    loaded = json.loads(current[0])
                    base = loaded if isinstance(loaded, dict) else {}
                except ValueError:
                    base = {}
            merged = {"id": 1, **base, **jsonable(values)}
            if self.store.swap(
                self.layout.status,
                canonical(merged),
                etag=current[1] if current else None,
            ):
                return
        raise StorageBusy("could not update the S3 audit verify status")

    # -- event writes ------------------------------------------------------------------------------

    def fetch_events(self, refs: Sequence[EventRef]) -> Iterator[tuple[EventRef, bytes | None]]:
        # Bound the number of large bodies in flight independently of the page size.
        for start in range(0, len(refs), 16):
            chunk = refs[start : start + 16]
            keys = [self.layout.event(ref.entry_id) for ref in chunk]
            for ref, (_, body) in zip(chunk, self.fetch(keys), strict=True):
                yield ref, body

    def iter_events(self, refs: Sequence[EventRef]) -> Iterator[dict[str, Any]]:
        for ref, body in self.fetch_events(refs):
            if body is not None and (row := decode_row(body, ref)) is not None:
                yield row

    def rows(self, refs: Sequence[EventRef]) -> list[dict[str, Any]]:
        return list(self.iter_events(refs))

    def rows_after(
        self,
        after: int,
        limit: int,
        *,
        since: datetime | None = None,
        until: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """Up to ``limit`` well-formed rows with id > ``after`` (and ``since <= created_at <
        until``), in id order — the S3 side of ``export_sql``'s query."""
        low, high = _naive(since), _naive(until)
        found: list[dict[str, Any]] = []
        page: list[EventRef] = []

        def drain() -> None:
            for row in self.rows(page):
                created = datetime.fromisoformat(row["created_at"])
                if (low is None or created >= low) and (high is None or created < high):
                    found.append(row)

        for ref in (r for batch in self.journal.above(after) for r in batch if r.etag):
            page.append(ref)
            if len(page) == 200:
                drain()
                page = []
                if len(found) >= limit:
                    break
        if page and len(found) < limit:
            drain()
        return found[:limit]

    def count_events(self) -> int:
        return self.index.catalog().count({})

    def is_empty(self) -> bool:
        view = S3View(self, None)
        return (
            not view.any_row()
            and not view.any_seal_record()
            and self.status() is None
            and not self.store.list_keys(self.layout.batches, limit=1)[0]
        )

    def read_row(self, event_id: int) -> dict[str, Any] | None:
        ref = self.journal.lookup(event_id)
        if ref is None or ref.etag is None:
            return None
        return next(iter(self.rows([ref])), None)

    def record(self, values: dict[str, Any], *, conn: Any = None) -> Receipt | None:
        """Persist an already signed event, or stage it in the caller's SQL transaction."""
        prepared = freeze_values(values)
        if conn is not None:
            from .outbox import stage

            stage(conn, self.stream, self.outbox_destination, prepared.body)
            return None
        return self.write(prepared)

    def batch_status(self) -> dict[str, int]:
        """Local explicit batch calls since this adapter was opened."""
        with self._batch_lock:
            return self._batch_counts.copy()

    def write_many(self, events: Sequence[PreparedEvent]) -> list[Receipt]:
        """Retry the entire original input on uncertainty. A fallback can partially commit."""
        with self._publish_slot(), self._append_lock:
            return self._write_many(events)

    def _write_many(self, events: Sequence[PreparedEvent]) -> list[Receipt]:
        from ..models import MAX_BATCH_BYTES
        from .journal import BATCH_SIZE

        batch = tuple(events)
        if (
            not 1 <= len(batch) <= BATCH_SIZE
            or sum(len(e.body.encode()) for e in batch) > MAX_BATCH_BYTES
        ):
            raise ValueError("batch exceeds S3 page bounds or is empty")
        with self._batch_lock:
            self._batch_counts["active"] += 1
        outcome = "errors"
        try:
            receipts = self.journal.append_group(batch)
            if receipts is None:
                receipts = [self._write(event) for event in batch]
                outcome = "fallback"
            else:
                outcome = "grouped"
            return receipts
        except ValueError:
            raise
        except Exception as exc:
            from ...prepared import UnknownBatchOutcome

            raise UnknownBatchOutcome(batch) from exc
        finally:
            with self._batch_lock:
                self._batch_counts["active"] -= 1
                self._batch_counts[outcome] += 1

    def write(self, prepared: PreparedEvent) -> Receipt:
        """Publish exact prepared bytes; preserve the retry token on ambiguous failures."""
        with self._publish_slot(), self._append_lock:
            return self._write(prepared)

    def _write(self, prepared: PreparedEvent) -> Receipt:
        try:
            return self.journal.append(prepared)
        except ValueError:
            raise
        except Exception as exc:
            if error_code(exc) in {
                "AccessDenied",
                "InvalidAccessKeyId",
                "SignatureDoesNotMatch",
                "NoSuchBucket",
            }:
                raise
            raise UnknownEventOutcome(prepared) from exc

    def get(self, locator: int | Receipt | str) -> dict[str, Any] | None:
        if isinstance(locator, int):
            row = self.read_row(locator)
            return row_dict(row) if row is not None else None
        key = locator.key if isinstance(locator, Receipt) else locator
        entry = self.layout.parse_event(key)
        ref = self.journal.locate(entry)
        if ref is None or ref.etag is None:
            return None
        try:
            body = (
                self.store.verify(locator)
                if isinstance(locator, Receipt)
                else self.store.read(locator)[0]
            )
        except FileNotFoundError:
            return None
        row = decode_row(body, ref)
        if row is None:
            raise ValueError("object is not an audit event")
        return row_dict(row)

    def import_provenance(self, event_id: int) -> dict[str, Any] | None:
        row = self.read_row(event_id)
        return row.get("provenance") if row is not None else None

    def history(
        self, wanted: dict[str, str], since: datetime | None, limit: int
    ) -> list[dict[str, Any]]:
        if since is not None and since.tzinfo is not None:
            since = since.astimezone(UTC).replace(tzinfo=None)
        return [row_dict(row) for row in self.matching(wanted, since, limit)]

    def matching(
        self, wanted: dict[str, str], since: datetime | None, limit: int
    ) -> list[dict[str, Any]]:
        """Raw rows matching exact column values (and ``since``), newest id first."""
        if limit <= 0:
            return []
        result = []
        for candidates in self.index.newest(wanted, since):
            while candidates:
                need = limit - len(result)
                for row in self.iter_events(candidates[:need]):
                    if SearchEntry.matches_row(row, wanted, since):
                        result.append(row)
                if len(result) == limit:
                    return result
                candidates = candidates[need:]
        return result
