"""Durable SQL archive discovery and exact, verified pruning eligibility."""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ...archive.restore import Restore

from sqlalchemy import Connection, and_, inspect, select

from ...._core.dialects import get_dialect
from ... import events, schema
from ...archive.store import Archive, fingerprint, provenance, sql_entry
from ...event_format import canonical
from ...log import AuditLog
from ...object_store import Receipt, digest


def lock_policy(conn: Connection) -> Any:
    """Serialize activation, selection and pruning on the policy row when present."""
    if not inspect(conn).has_table(schema.archive_policy.name):
        return None  # An existing pre-archive deployment remains supported.
    policy = conn.execute(
        get_dialect(conn.engine).with_row_lock(
            select(schema.archive_policy).where(schema.archive_policy.c.id == "1")
        )
    ).first()
    if policy is None:
        raise ValueError("archive policy row missing; repair/upgrade the audit schema")
    return policy


def import_provenance(conn: Connection, event_id: int) -> dict[str, Any] | None:
    """Read original identity for an imported event without changing the SQL event surface."""
    if not inspect(conn).has_table(schema.archive_imports.name):
        return None
    return _provenance(conn, event_id)


def _provenance(conn: Connection, event_id: int) -> dict[str, Any] | None:
    value = conn.execute(
        select(schema.archive_imports.c.provenance).where(
            schema.archive_imports.c.event_id == event_id
        )
    ).scalar_one_or_none()
    return json.loads(value) if value is not None else None


def entry_for(stream: str, row: Any, provenance: dict[str, Any] | None) -> dict[str, Any]:
    """Build a stored row's archive entry; ``provenance`` is its import record, if any."""
    event = events._row_to_dict(row)
    if provenance is not None:
        event["provenance"] = provenance
    entry = sql_entry(stream, event)
    # MACs cover the stored JSON strings, including their whitespace/order. Never re-encode
    # these bytes when copying a SQL row, even if they decode to the same Python payload.
    for field in ("data", "changes", "context"):
        entry["event"][field] = row._mapping[field]
    entry["identity"] = f"{row.id}:{digest(canonical(entry['event']))}"
    signed = {name: row._mapping[name] for name in ("entry_id", "row_mac", "key_id")}
    if any(value is not None for value in signed.values()):
        entry["integrity"] = signed
    return entry


def source_entry(
    conn: Connection, stream: str, row: Any, *, include_import_metadata: bool = True
) -> dict[str, Any]:
    provenance = _provenance(conn, row.id) if include_import_metadata else None
    return entry_for(stream, row, provenance)


def verified_ids(
    conn: Connection, stream: str, rows: Sequence[Any], *, span: tuple[int, int] | None = None
) -> set[int]:
    """IDs among ``rows`` whose exact content sits in a verified archive batch, in one query.

    Matches content, not just a potentially reused SQLite integer ID: the stored fingerprint
    covers the row bytes, its signature columns, and any import provenance, so it is recomputed
    here from the same inputs. ``span`` selects the members in ``(low, high]`` by range (a whole
    seal range); otherwise the rows' IDs are listed.
    """
    if not rows:
        return set()
    member, batches, imports = (
        schema.archive_members,
        schema.archive_batches,
        schema.archive_imports,
    )
    predicate = (
        and_(member.c.event_id > span[0], member.c.event_id <= span[1])
        if span is not None
        else member.c.event_id.in_([row.id for row in rows])
    )
    archived = {
        event_id: (stored, json.loads(raw) if raw is not None else None)
        for event_id, stored, raw in conn.execute(
            select(member.c.event_id, member.c.fingerprint, imports.c.provenance)
            .select_from(
                member.join(batches, member.c.batch_id == batches.c.id).outerjoin(
                    imports, imports.c.event_id == member.c.event_id
                )
            )
            .where(predicate, batches.c.receipt.is_not(None))
        )
    }
    return {
        row.id
        for row in rows
        if row.id in archived
        and fingerprint(entry_for(stream, row, archived[row.id][1])) == archived[row.id][0]
    }


def restore_sql(archive: Archive, receipts: list[Receipt | str], target: AuditLog) -> int:
    """Restore complete SQL archives into an empty target, atomically; dedupe overlaps."""
    from ...archive.restore import verified_input

    with verified_input(archive, receipts) as entries:
        return _insert_restore(entries, target)


def _insert_restore(entries: Restore, target: AuditLog) -> int:
    native_sql = all(source == "sql" for source, _ in entries.sources)
    if native_sql and len(entries.sources) > 1:
        raise ValueError("restore one SQL stream into each empty target")
    if native_sql and entries.reused:
        raise ValueError("source reused SQL IDs; restore these batches into separate targets")
    with get_dialect(target.engine).begin_claim_tx(target.engine) as conn:
        if conn.execute(select(schema.audit_events.c.id).limit(1)).first() is not None:
            raise ValueError("restore requires an empty target")
        if conn.execute(select(schema.archive_imports.c.event_id).limit(1)).first() is not None:
            raise ValueError("restore requires an isolated target without old import metadata")
        if conn.execute(select(schema.seals.c.id).limit(1)).first() is not None:
            raise ValueError("restore requires an isolated target without old integrity records")
        if conn.execute(select(schema.verify_status.c.id).limit(1)).first() is not None:
            raise ValueError("restore requires an isolated target without old verification state")
        from datetime import datetime

        for entry in entries:
            event = dict(entry["event"])
            event["created_at"] = datetime.fromisoformat(event["created_at"]).replace(tzinfo=None)
            if native_sql:
                event["id"] = entry["original_id"]
                event.update(entry.get("integrity", {}))
            result = conn.execute(schema.audit_events.insert().values(**event))
            primary_key = result.inserted_primary_key
            if primary_key is None:
                raise ValueError("provider did not return the restored event identity")
            ident = primary_key[0]
            events.index_context(conn, ident, event.get("context"))
            origin = entry.get("envelope", {}).get("provenance") or provenance(entry)
            conn.execute(
                schema.archive_imports.insert().values(
                    event_id=ident, provenance=canonical(origin).decode()
                )
            )
        if entries:
            get_dialect(target.engine).reset_identity(conn, schema.audit_events)
    return len(entries)
