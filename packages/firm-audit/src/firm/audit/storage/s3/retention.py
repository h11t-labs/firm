"""Resumable floor advances and event retirement."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from ...event_format import canonical
from ...integrity import HmacSigner
from .. import SealConflict
from .archive import Ledger
from .codec import jsonable
from .journal import EventRef
from .seals import Seals, _parse


class PruneBlocked(ValueError):
    """The pending prune cannot record its floor, which comes before any removal."""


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
        self._guard()
        self.storage.journal.retire(
            [EventRef(row["id"], row["entry_id"]) for row in rows], guard=self._renew
        )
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
        self._guard()
        intent = PruneIntent(through, floor).encode()
        signed = self._sign(PruneIntent(through, floor))
        intent = canonical({**json.loads(intent), "authorization": signed})
        while not self.store.swap(self.layout.prune, intent, etag=None):
            self.complete_pending_prune()  # never expected under the lease; finish it first
        return self.complete_pending_prune()

    def _sign(self, intent: PruneIntent) -> str:
        from ...verify import seal_is_intact

        ring = self.storage.verifier.seal_keyring if self.storage.verifier else {}
        record = _parse(canonical({"id": 1, **jsonable(intent.floor)}))
        if not record.key_id or not seal_is_intact(record, ring):
            raise ValueError("untrusted S3 prune floor")
        # A floor alone is portable across streams sharing keys. Bind recovery
        # to this exact destination, including the bucket and prefix.
        return HmacSigner(ring[record.key_id]).sign(
            canonical(
                [
                    "firm-prune-v1",
                    self.store.identity,
                    self.layout.root,
                    json.loads(intent.encode()),
                ]
            )
        )

    def complete_pending_prune(self) -> int:
        """Finish a floor advance whose intent is on record (idempotent; resumes after a crash):
        floor record, covered seals, covered events, then the intent itself."""
        current = self.store.read_tagged(self.layout.prune)
        if current is None:
            return 0
        intent = PruneIntent.decode(current[0])
        through = intent.through
        if not HmacSigner.tags_match(
            self._sign(intent), json.loads(current[0]).get("authorization", "")
        ):
            raise ValueError("invalid S3 prune authorization")
        self._guard()
        try:
            self.insert_seal(**intent.floor)
        except SealConflict as exc:
            existing = self.store.read_tagged(self.layout.seal("floor", None, through))
            if existing is None:
                raise PruneBlocked(f"cannot finish the pending S3 prune: {exc}") from exc
            if json.loads(existing[0]).get("seal_mac") != intent.floor["seal_mac"]:
                raise ValueError(f"another floor blocks the pending S3 prune: {exc}") from exc
        # Covered seals go before their rows: a reader without the lease that looks mid-way then
        # sees an honest unsealed tail, never seals over rows that are half gone.
        covered = [
            self.layout.seal("seal", record.from_id, record.to_id or 0)
            for record in self.seal_records()
            if record.kind == "seal" and record.to_id is not None and record.to_id <= through
        ]
        self._guard()
        self.store.delete_keys(covered)
        deleted = 0
        for page in self._pages(0, through):
            self.storage.journal.retire(page, guard=self._renew)
            deleted += len(page)
        self.store.delete_keys(
            self.layout.archive_member(event_id, fingerprint, batch_id)
            for event_id, (fingerprint, batch_id) in self._members(0, through).items()
        )
        self._guard()
        self.store.delete_if_match(self.layout.prune, current[1])
        return deleted
