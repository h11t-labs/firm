"""Seal records and activation."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import replace
from itertools import count
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from ...event_format import canonical
from ...integrity import canonical_created_at
from .. import ACTIVATION_FROM_ID, SealConflict

if TYPE_CHECKING:
    from ...verify import SealRecord, SealRecords

from .scope import Scope


def _parse(body: bytes | None) -> SealRecord:
    """Parse one seal object. Anything malformed still has to surface, and fail, as a record."""
    from ...verify import _parse_seal_record

    try:
        row = json.loads(body) if body is not None else {}
    except (ValueError, UnicodeDecodeError):
        row = {}
    if not isinstance(row, dict):
        row = {}

    def text(name: str, chars: int) -> str | None:
        value = row.get(name)
        return None if value is None else str(value)[: chars + 1]

    ident = row.get("id")
    return _parse_seal_record(
        SimpleNamespace(
            id=ident if type(ident) is int else None,
            kind=text("kind", 32),
            from_id=text("from_id", 64),
            to_id=text("to_id", 64),
            row_count=text("row_count", 64),
            rows_mac=text("rows_mac", 64),
            seal_mac=text("seal_mac", 64),
            sealed_at=text("sealed_at", 64),
            key_id=text("key_id", 16),
        )
    )


def _ordered(parsed: list[SealRecord]) -> list[SealRecord]:
    """Records by id, numbering those without a usable one below all others."""
    synthetic = count(-1, -1)
    return sorted(
        (r if r.id is not None else replace(r, id=next(synthetic)) for r in parsed),
        key=lambda record: record.id,
    )


class Seals(Scope):
    """Seal records and activation."""

    # -- seal records -----------------------------------------------------------------------------

    def seal_records(self) -> SealRecords:
        from ...verify import _MAX_SEAL_RECORDS, SealRecords

        keys = list(self.store.iter_keys(self.layout.seals))
        parsed = _ordered([_parse(body) for _, body in self.storage.fetch(keys)])
        records = SealRecords(parsed[:_MAX_SEAL_RECORDS])
        records.capped = len(parsed) > _MAX_SEAL_RECORDS
        return records

    def known_seal_records(self) -> SealRecords:
        """One LIST per 1,000 records, plus a GET for each one that is new or has another ETag.

        Never capped: a cap drops the newest records, and sealing continues from those.
        """
        from ...verify import SealRecords

        seen = self.storage.seen_seals
        current = {
            key: seen[key] if tag is not None and key in seen and seen[key][0] == tag else None
            for key, tag in self.store.iter_objects(self.layout.seals)
        }
        unread = [key for key, known in current.items() if known is None]
        for key, (tag, body) in zip(unread, self.storage.fetch_tagged(unread), strict=True):
            if tag is None:
                del current[key]  # retention removed it after the LIST
            else:
                current[key] = tag, _parse(body)
        known = {key: value for key, value in current.items() if value is not None}
        # Replaced, never mutated: concurrent callers can at worst read an object again.
        self.storage.seen_seals = known
        return SealRecords(_ordered([record for _, record in known.values()]))

    def any_seal_record(self) -> bool:
        return bool(self.store.list_keys(self.layout.seals, limit=1)[0])

    def activation_exists(self) -> bool:
        return self.store.exists(self.layout.seal("activation", ACTIVATION_FROM_ID, 0))

    def lock_activation(self) -> bool:
        # The lease already makes this scope exclusive; only presence matters here.
        return self.activation_exists()

    def signer_mismatch(self, allowed: Sequence[str]) -> tuple[bool, str | None]:
        permitted = set(allowed)
        for record in self.known_seal_records():
            if record.key_id is None or record.key_id not in permitted:
                return True, record.key_id
        return False, None

    def seal_hwm(self) -> int:
        return max(
            (
                record.to_id
                for record in self.known_seal_records()
                if record.kind in {"activation", "floor", "seal"} and record.to_id is not None
            ),
            default=0,
        )

    def insert_seal(self, **values: Any) -> None:
        records = self.known_seal_records()
        record = {
            "id": max((r.id for r in records), default=0) + 1,
            **values,
            "sealed_at": canonical_created_at(values["sealed_at"]),
        }
        key = self.layout.seal(values["kind"], values["from_id"], values["to_id"])
        if not self.store.swap(key, canonical(record), etag=None):
            raise SealConflict(f"a seal record already exists at {key}")
