"""Resumable floor advances and event retirement."""

from __future__ import annotations

import json
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from ...event_format import canonical
from .. import SealConflict
from .archive import Ledger
from .codec import jsonable
from .seals import Seals


@dataclass(frozen=True)
class PruneIntent:
    """Only a floor record can authorize resuming a deletion through its signed boundary."""

    through: int
    floor: dict[str, Any]

    def encode(self) -> bytes:
        return canonical({"through": self.through, "floor": jsonable(self.floor)})

    @classmethod
    def decode(cls, raw: bytes) -> PruneIntent:
        data = json.loads(raw)
        floor = data["floor"]
        through = data["through"]
        if (
            type(through) is not int
            or through <= 0
            or floor.get("kind") != "floor"
            or floor.get("to_id") != through
        ):
            raise ValueError("inconsistent S3 prune intent")
        floor["sealed_at"] = datetime.fromisoformat(floor["sealed_at"])
        return cls(through, floor)


class Pruning(Ledger, Seals):
    """Resumable floor advances and event retirement."""

    # -- deletion ----------------------------------------------------------------------------------

    def delete_rows(self, ids: Sequence[int]) -> None:
        rows = [self._expired_rows[event_id] for event_id in ids if event_id in self._expired_rows]
        self.storage.delete_events(rows)
        if ids:
            gone = set(ids)
            members = self._members(min(gone) - 1, max(gone))
            self.store.delete_keys(
                self.layout.archive_member(event_id, fingerprint, batch_id)
                for event_id, (fingerprint, batch_id) in members.items()
                if event_id in gone
            )

    def advance_floor(self, floor: dict[str, Any], *, through: int) -> int:
        """Record the floor advance as an intent, then complete it. Many objects change, so
        the intent is what makes this atomic in effect: any later lease holder finishes it."""
        intent = PruneIntent(through, floor).encode()
        while not self.store.swap(self.layout.prune, intent, etag=None):
            self.complete_pending_prune()  # never expected under the lease; finish it first
        return self.complete_pending_prune()

    def complete_pending_prune(self) -> int:
        """Finish a floor advance whose intent is on record (idempotent; resumes after a crash):
        floor record, covered seals, covered events, then the intent itself."""
        current = self.store.read_tagged(self.layout.prune)
        if current is None:
            return 0
        intent = PruneIntent.decode(current[0])
        through = intent.through
        with suppress(SealConflict):  # already written by an interrupted attempt
            self.insert_seal(**intent.floor)
        # Covered seals go before their rows: a reader without the lease that looks mid-way then
        # sees an honest unsealed tail, never seals over rows that are half gone.
        covered = [
            self.layout.seal("seal", record.from_id, record.to_id or 0)
            for record in self.seal_records()
            if record.kind == "seal" and record.to_id is not None and record.to_id <= through
        ]
        self.store.delete_keys(covered)
        self.storage.index.invalidate(ref.id for ref in self._coordinates if ref.id <= through)
        deleted = 0
        for page in self._pages(0, through):
            self.store.delete_keys(self.layout.event(ref.entry_id) for ref in page)
            deleted += len(page)
        self.store.delete_keys(
            self.layout.archive_member(event_id, fingerprint, batch_id)
            for event_id, (fingerprint, batch_id) in self._members(0, through).items()
        )
        self.store.delete_keys([self.layout.prune])
        return deleted
