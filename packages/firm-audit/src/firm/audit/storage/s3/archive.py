"""Recoverable archive reservations and pruning evidence."""

from __future__ import annotations

import json
from collections.abc import Sequence
from itertools import islice
from typing import Any

from ...event_format import canonical
from .. import StorageBusy
from ..models import ArchiveBatch, ArchivePolicy
from .layout import _ID_DIGITS
from .rows import EventRows, StoredEvent


class Ledger(EventRows):
    """Recoverable archive reservations and pruning evidence."""

    # -- archive-before-prune ----------------------------------------------------------------------

    def archive_policy(self) -> ArchivePolicy | None:
        """The persisted archive policy (stream/destination unset until ``enable()``)."""
        current = self.store.read_tagged(self.layout.archive_policy)
        value = json.loads(current[0]) if current is not None else {}
        return ArchivePolicy(stream=value.get("stream"), destination=value.get("destination"))

    def set_archive_policy(self, stream: str, destination: str) -> None:
        current = self.store.read_tagged(self.layout.archive_policy)
        body = canonical({"stream": stream, "destination": destination})
        if not self.store.swap(
            self.layout.archive_policy, body, etag=current[1] if current else None
        ):
            raise StorageBusy("the archive policy changed while enabling it")

    def pending_archive_batch(self) -> ArchiveBatch | None:
        for key in self.store.iter_keys(self.layout.archive_pending):
            batch_id = key[len(self.layout.archive_pending) :]
            frozen, _ = self.store.read(key)
            receipt = self.store.read_tagged(self.layout.archive_batch(batch_id))
            if receipt is not None and json.loads(receipt[0]).get("receipt") is not None:
                self.finish_acknowledgement(batch_id)
                continue
            batch = ArchiveBatch(batch_id, frozen.decode())
            self._reserve_members(batch)
            return batch
        return None

    def finish_acknowledgement(self, batch_id: str) -> None:
        # The receipt is durable. Both remaining transitions are safe to replay.
        self.storage._create_all([f"{self.layout.archive_acked}{batch_id}"])
        self.store.delete_keys([f"{self.layout.archive_pending}{batch_id}"])

    def _members(self, low: int = 0, high: int | None = None) -> dict[int, tuple[str, str]]:
        """``event_id → (fingerprint, batch_id)`` for members with id in ``(low, high]``."""
        start = f"{self.layout.archive_members}{low:0{_ID_DIGITS}d}." if low > 0 else ""
        found: dict[int, tuple[str, str]] = {}
        for key in self.store.iter_keys(self.layout.archive_members, after=start):
            parsed = self.layout.parse_member(key)
            if parsed is None:
                continue
            event_id, fingerprint, batch_id = parsed
            if high is not None and event_id > high:
                break
            found[event_id] = (fingerprint, batch_id)
        return found

    def unreserved_rows(self, limit: int) -> list[Any]:
        reserved = self._members()

        wanted = list(
            islice((ref for ref in self.storage.journal.entries() if ref.id not in reserved), limit)
        )
        return self.storage.rows(wanted)

    def archive_entry(self, stream: str, row: Any) -> dict[str, Any]:
        from ...archive import row_entry

        return row_entry("s3", stream, row)

    def reserve_archive_batch(self, batch: ArchiveBatch) -> None:
        # A single immutable PUT makes the complete intent discoverable before
        # any member can exclude a source row from later discovery.
        self.store.put(self.layout.archive_pending + batch.id, batch.body.encode())
        self._reserve_members(batch)

    def _reserve_members(self, batch: ArchiveBatch) -> None:
        self.storage._create_all(
            [
                self.layout.archive_member(m.event_id, m.fingerprint, m.batch_id)
                for m in batch.members()
            ]
        )

    def verified_ids(
        self, stream: str, rows: Sequence[StoredEvent], *, span: tuple[int, int] | None = None
    ) -> set[int]:
        """Ids among ``rows`` whose exact content sits in an acknowledged batch (keys only,
        plus recomputing each row's fingerprint, as the SQL guard does)."""
        from ...archive.store import fingerprint

        if not rows:
            return set()
        by_id = {row.id: row.values for row in rows}
        low, high = span if span is not None else (min(by_id) - 1, max(by_id))
        members = self._members(max(low, 0), high)
        acked = {
            key[len(self.layout.archive_acked) :]
            for key in self.store.iter_keys(self.layout.archive_acked)
        }
        return {
            event_id
            for event_id, row in by_id.items()
            if event_id in members
            and members[event_id][1] in acked
            and fingerprint(self.archive_entry(stream, row)) == members[event_id][0]
        }
