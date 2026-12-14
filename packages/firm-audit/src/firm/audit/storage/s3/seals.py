"""Seal records and activation."""

from __future__ import annotations

import json
from collections.abc import Sequence
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from ...event_format import canonical
from ...integrity import canonical_created_at
from .. import ACTIVATION_FROM_ID, SealConflict

if TYPE_CHECKING:
    from ...verify import SealRecords

from .scope import Scope


class Seals(Scope):
    """Seal records and activation."""

    # -- seal records -----------------------------------------------------------------------------

    def _seal_rows(self) -> list[dict[str, Any] | None]:
        keys = list(self.store.iter_keys(self.layout.seals))
        rows: list[dict[str, Any] | None] = []
        for _, body in self.storage.fetch(keys):
            try:
                value = json.loads(body) if body is not None else None
            except (ValueError, UnicodeDecodeError):
                value = None
            rows.append(value if isinstance(value, dict) else None)
        return rows

    def seal_records(self) -> SealRecords:
        from ...verify import _MAX_SEAL_RECORDS, SealRecords, _parse_seal_record

        def text(value: Any, chars: int) -> str | None:
            return None if value is None else str(value)[: chars + 1]

        records = SealRecords()
        parsed = []
        synthetic = -1
        for row in self._seal_rows():
            if row is None:
                row = {}
            record_id = row.get("id")
            if not isinstance(record_id, int) or isinstance(record_id, bool):
                # A malformed object still has to surface (and fail) in verification.
                record_id, synthetic = synthetic, synthetic - 1
            parsed.append(
                _parse_seal_record(
                    SimpleNamespace(
                        id=record_id,
                        kind=text(row.get("kind"), 32),
                        from_id=text(row.get("from_id"), 64),
                        to_id=text(row.get("to_id"), 64),
                        row_count=text(row.get("row_count"), 64),
                        rows_mac=text(row.get("rows_mac"), 64),
                        seal_mac=text(row.get("seal_mac"), 64),
                        sealed_at=text(row.get("sealed_at"), 64),
                        key_id=text(row.get("key_id"), 16),
                    )
                )
            )
        parsed.sort(key=lambda record: record.id)
        records.extend(parsed[:_MAX_SEAL_RECORDS])
        records.capped = len(parsed) > _MAX_SEAL_RECORDS
        return records

    def any_seal_record(self) -> bool:
        return bool(self.store.list_keys(self.layout.seals, limit=1)[0])

    def activation_exists(self) -> bool:
        return self.store.exists(self.layout.seal("activation", ACTIVATION_FROM_ID, 0))

    def lock_activation(self) -> bool:
        # The lease already makes this scope exclusive; only presence matters here.
        return self.activation_exists()

    def signer_mismatch(self, allowed: Sequence[str]) -> tuple[bool, str | None]:
        permitted = set(allowed)
        for record in self.seal_records():
            if record.key_id is None or record.key_id not in permitted:
                return True, record.key_id
        return False, None

    def seal_hwm(self) -> int:
        return max(
            (
                record.to_id
                for record in self.seal_records()
                if record.kind in {"activation", "floor", "seal"} and record.to_id is not None
            ),
            default=0,
        )

    def insert_seal(self, **values: Any) -> None:
        records = self.seal_records()
        record = {
            "id": max((r.id for r in records), default=0) + 1,
            **values,
            "sealed_at": canonical_created_at(values["sealed_at"]),
        }
        key = self.layout.seal(values["kind"], values["from_id"], values["to_id"])
        if not self.store.swap(key, canonical(record), etag=None):
            raise SealConflict(f"a seal record already exists at {key}")
