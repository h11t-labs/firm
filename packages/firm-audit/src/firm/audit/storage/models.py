"""Immutable records at the boundary between archive policy and persistence."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from ..event_format import canonical
from ..object_store import MAX_OBJECT_BYTES

# Leave space for frozen input metadata and gzip framing even for incompressible data.
MAX_BATCH_BYTES = MAX_OBJECT_BYTES - 64 * 1024
MAX_EVENT_BYTES = MAX_BATCH_BYTES - 4096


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
        parts = []
        size = 2
        for entry in entries:
            part = canonical(entry)
            size += len(part) + bool(parts)
            if size > MAX_BATCH_BYTES:
                if not parts:
                    raise ValueError(f"archive event {entry['original_id']} exceeds the size limit")
                break
            parts.append(part)
        return cls(batch_id, (b"[" + b",".join(parts) + b"]").decode())

    def members(self) -> list[ArchiveMember]:
        from ..archive.store import fingerprint

        return [
            ArchiveMember(entry["original_id"], fingerprint(entry), self.id)
            for entry in json.loads(self.body)
        ]
