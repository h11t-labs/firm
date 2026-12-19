"""Transactional archive search hints. Never used as evidence for deletion."""

from __future__ import annotations

import json
from typing import Any

from sqlalchemy import Connection, inspect, literal, or_, select

from ...._core.dialects import get_dialect
from ... import schema
from ...archive.store import fingerprint
from .archive import entry_for

_events = schema.audit_events
_imports = schema.archive_imports
_members = schema.archive_members
_index = schema.archive_index


def _token(conn: Connection) -> Any:
    token = get_dialect(conn.engine).row_token(*_events.c, _imports.c.provenance)
    # SQLite triggers remove the index row on any change to either table.
    return literal("tracked") if token is None else token


def index_members(conn: Connection, stream: str, ids: list[int]) -> None:
    """Check original membership once, on reservation or migration, in bounded chunks."""
    if not inspect(conn).has_table(_index.name):
        return
    for start in range(0, len(ids), 400):
        stmt = (
            select(
                _events, _imports.c.provenance, _members.c.fingerprint, _token(conn).label("token")
            )
            .join_from(_members, _events, _events.c.id == _members.c.event_id)
            .outerjoin(_imports, _imports.c.event_id == _events.c.id)
            .where(_members.c.event_id.in_(ids[start : start + 400]))
        )
        records = []
        for row in conn.execute(stmt):
            provenance = json.loads(row.provenance) if row.provenance is not None else None
            if row.token and fingerprint(entry_for(stream, row, provenance)) == row.fingerprint:
                records.append(
                    {
                        "event_id": row.id,
                        "stream": stream,
                        "fingerprint": row.fingerprint,
                        "token": row.token,
                    }
                )
        if records:
            conn.execute(_index.insert(), records)


def unchecked(conn: Connection, stream: str, candidates: Any, acknowledged: Any) -> Any:
    """Send only absent or changed candidates through the canonical Python encoder."""
    if not inspect(conn).has_table(_index.name):
        return candidates
    return candidates.outerjoin(_index, _index.c.event_id == acknowledged.c.event_id).where(
        or_(
            _index.c.event_id.is_(None),
            _index.c.stream != stream,
            _index.c.fingerprint != acknowledged.c.fingerprint,
            _index.c.token.is_distinct_from(_token(conn)),
        )
    )
