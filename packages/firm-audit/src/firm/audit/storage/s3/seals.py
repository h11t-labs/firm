"""Seal records and activation."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import replace
from functools import cached_property
from itertools import count
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from ...event_format import canonical
from ...integrity import HmacSigner, canonical_created_at
from .. import ACTIVATION_FROM_ID, SealConflict

if TYPE_CHECKING:
    from ...integrity import Key
    from ...verify import SealRecord, SealRecords

from .scope import Scope

_SEAL_PAGE = 128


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
        from itertools import islice

        from ...verify import SealRecords, seal_is_intact

        ring = self._ring()
        keys = self.store.iter_keys(self.layout.seals)
        parsed = []
        while chunk := list(islice(keys, _SEAL_PAGE)):
            self._renew()
            for key, body in self.storage.fetch(chunk):
                record = _parse(body)
                # Sealing and pruning build on this signature, so judge it along with the record.
                if (
                    body is not None
                    and seal_is_intact(record, ring)
                    and self._signers(key, body, record, ring) is None
                ):
                    record = replace(record, errors=("the sealing checkpoint is not authentic",))
                parsed.append(record)
        return SealRecords(_ordered(parsed))

    def _ring(self) -> dict[str, Key]:
        return self.storage.verifier.seal_keyring if self.storage.verifier else {}

    def _signers(
        self, key: str, body: bytes, record: SealRecord, ring: dict[str, Key]
    ) -> list[str] | None:
        """The signer history of an intact record, or ``None`` if the checkpoint is forged."""
        data = json.loads(body)
        signature = data.pop("checkpoint_mac", "")
        message = canonical(["seal-v1", self.layout.root, key, data])
        if not HmacSigner(ring[record.key_id or ""]).verify(message, signature):
            return None
        return data["signers"]

    @cached_property
    def _tips(self) -> tuple[SealRecords, set[str]]:
        """Only the activation, newest range and newest floor can advance coverage.
        Their signed checkpoints include the signer history, even on a new pod.
        """
        from ...verify import SealRecords, seal_is_intact

        seen = self.storage.seen_seals
        current = {}
        for prefix in ("activation", "s-", "f-"):
            pair = next(self.store.iter_objects(self.layout.seals + prefix, page=1), None)
            if pair:
                key, etag = pair
                if etag and key in seen and seen[key][0] == etag:
                    current[key] = seen[key]
                else:
                    current[key] = None
        unread = [key for key, known in current.items() if not known]
        ring = self._ring()
        for key, (tag, body) in zip(unread, self.storage.fetch_tagged(unread), strict=True):
            if tag is None or body is None:
                raise SealConflict("seal changed while reading checkpoint")
            record = _parse(body)
            if not record.key_id or not seal_is_intact(record, ring):
                raise SealConflict("REFUSED to extend Layer-2 history: untrusted checkpoint")
            signers = self._signers(key, body, record, ring)
            if signers is None:
                raise SealConflict("REFUSED invalid sealing checkpoint")
            current[key] = (tag, record, signers)
        known = {key: value for key, value in current.items() if value is not None}
        self.storage.seen_seals = known
        return SealRecords(_ordered([v[1] for v in known.values()])), {
            sid for v in known.values() for sid in v[2]
        }

    def known_seal_records(self) -> SealRecords:
        return self._tips[0]

    def sealing_idle(self) -> bool:
        if not self.activation_exists() or self.store.exists(self.layout.prune):
            return False
        key = next(self.store.iter_keys(self.layout.batches, page=1), None)
        if key is None:
            return False
        page, _ = self.storage.journal._read(self.storage.journal._number(key))
        return bool(page and page[-1].id <= self.seal_hwm())

    def any_seal_record(self) -> bool:
        return bool(self.store.list_keys(self.layout.seals, limit=1)[0])

    def activation_exists(self) -> bool:
        return self.store.exists(self.layout.seal("activation", ACTIVATION_FROM_ID, 0))

    def lock_activation(self) -> bool:
        # The lease already makes this scope exclusive; only presence matters here.
        return self.activation_exists()

    def signer_mismatch(self, allowed: Sequence[str]) -> tuple[bool, str | None]:
        unknown = self._tips[1].difference(allowed)
        return bool(unknown), next(iter(unknown), None)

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
        verifier = self.storage.verifier
        if not verifier:
            raise SealConflict("missing signer")
        record["signers"] = sorted(self._tips[1] | {values["key_id"]})
        record["checkpoint_mac"] = HmacSigner(verifier.seal_keyring[values["key_id"]]).sign(
            canonical(["seal-v1", self.layout.root, key, record])
        )
        self._guard()
        if not self.store.swap(key, canonical(record), etag=None):
            raise SealConflict(f"a seal record already exists at {key}")
        del self._tips
