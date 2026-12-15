"""Object keys and sortable index coordinates for one audit stream."""

from __future__ import annotations

import re
from dataclasses import dataclass

_ID_DIGITS = 20


@dataclass(frozen=True)
class Layout:
    """Every object key of one stream."""

    root: str

    @property
    def batches(self) -> str:
        return f"{self.root}batches/"

    @property
    def head(self) -> str:
        return f"{self.root}state/head.json"

    @property
    def lease(self) -> str:
        return f"{self.root}state/lease.json"

    @property
    def prune(self) -> str:
        return f"{self.root}state/prune.json"

    @property
    def status(self) -> str:
        return f"{self.root}state/verify.json"

    @property
    def events(self) -> str:
        return f"{self.root}events/"

    @property
    def seals(self) -> str:
        return f"{self.root}seals/"

    def ticket(self, entry_id: str) -> str:
        self.event(entry_id)
        return f"{self.root}tickets/{entry_id}.json"

    def event(self, entry_id: str) -> str:
        if not re.fullmatch(r"[0-7][0-9A-HJKMNP-TV-Z]{25}", entry_id):
            raise ValueError("invalid event ULID")
        return f"{self.events}{entry_id}.json"

    def parse_event(self, key: str) -> str:
        entry_id = key.removeprefix(self.events).removesuffix(".json")
        if key != self.event(entry_id):
            raise ValueError("invalid event object key")
        return entry_id

    # The archive-before-prune ledger (the SQL archive_* tables). Membership lives entirely in
    # its key, so the prune guard reads keys only.
    @property
    def archive_policy(self) -> str:
        return f"{self.root}archive-ledger/policy.json"

    def archive_batch(self, batch_id: str) -> str:
        return f"{self.root}archive-ledger/batches/{batch_id}.json"

    @property
    def archive_pending(self) -> str:
        return f"{self.root}archive-ledger/pending/"

    @property
    def archive_acked(self) -> str:
        return f"{self.root}archive-ledger/acked/"

    @property
    def archive_members(self) -> str:
        return f"{self.root}archive-ledger/members/"

    def archive_member(self, event_id: int, fingerprint: str, batch_id: str) -> str:
        return f"{self.archive_members}{event_id:0{_ID_DIGITS}d}-{fingerprint}-{batch_id}"

    def parse_member(self, key: str) -> tuple[int, str, str] | None:
        name = key[len(self.archive_members) :]
        digits, fingerprint, batch_id = name[:_ID_DIGITS], name[21:85], name[86:]
        if not digits.isdigit() or len(fingerprint) != 64 or not batch_id:
            return None
        return int(digits), fingerprint, batch_id

    def seal(self, kind: str, from_id: int | None, to_id: int) -> str:
        if kind == "activation":
            return f"{self.root}seals/activation.json"
        if kind == "seal":
            # ``from_id`` is the arbiter, exactly like the SQL unique index on it.
            return (
                f"{self.root}seals/s-{10**_ID_DIGITS - 1 - int(from_id or 0):0{_ID_DIGITS}d}.json"
            )
        return f"{self.root}seals/f-{10**_ID_DIGITS - 1 - to_id:0{_ID_DIGITS}d}.json"
