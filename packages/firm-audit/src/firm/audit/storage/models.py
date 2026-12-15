"""Immutable records at the boundary between archive policy and persistence."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from ..event_format import canonical


@dataclass(frozen=True)
class ArchivePolicy:
    stream: str | None
    destination: str | None


@dataclass(frozen=True)
class ArchiveMember:
    event_id: int
    fingerprint: str
    batch_id: str


@dataclass(frozen=True)
class ArchiveBatch:
    id: str
    body: str

    @classmethod
    def freeze(cls, batch_id: str, entries: list[dict[str, Any]]) -> ArchiveBatch:
        raw = canonical(entries)
        if len(raw) > 8 * 1024 * 1024:
            raise ValueError("batch exceeds 8 MiB; reduce batch_size")
        return cls(batch_id, raw.decode())

    def members(self) -> list[ArchiveMember]:
        from ..archive.store import fingerprint

        return [
            ArchiveMember(entry["original_id"], fingerprint(entry), self.id)
            for entry in json.loads(self.body)
        ]
