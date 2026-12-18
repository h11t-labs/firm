"""Transactional outbox delivery for AuditLog with S3 storage.

S3 cannot take part in a SQL transaction, so an event recorded with ``conn`` is staged as a row
in ``firm_audit_s3_outbox`` inside the caller's transaction: it commits or rolls back with the
caller's work. A relay (:func:`flush`, or the log's ``outbox_engine`` background loop) then writes
each staged event to S3 and deletes its row. The S3 write is idempotent per prepared event, so a
relay that dies after writing but before deleting simply writes it again (at least once, never
twice): the guarantee is "committed ⇒ it will appear", not "committed ⇒ it is there".
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from sqlalchemy import Connection, Engine, delete, select

from ...._core.clock import now_utc
from ...._core.database import transaction
from ...._core.poller import InterruptiblePoller
from ...._core.s3.objects import MAX_OBJECT_BYTES
from ... import schema
from ..models import MAX_EVENT_BYTES

if TYPE_CHECKING:
    from ...log import AuditLog

_outbox = schema.s3_outbox


def create_outbox(bind: Engine | Connection) -> None:
    """Create only the outbox table (the caller's database needs no other audit table)."""
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from sqlalchemy import Column, String, inspect

    if isinstance(bind, Engine):
        with bind.begin() as conn:
            create_outbox(conn)
        return
    _outbox.create(bind, checkfirst=True)
    if not any(c["name"] == "destination" for c in inspect(bind).get_columns(_outbox.name)):
        Operations(MigrationContext.configure(bind)).add_column(
            _outbox.name, Column("destination", String(64))
        )


def stage(conn: Connection, stream: str, destination: str, body: str) -> None:
    """Insert one prepared event into the outbox on the caller's connection and transaction."""
    import json

    if len(body.encode()) > min(MAX_EVENT_BYTES, MAX_OBJECT_BYTES):
        raise ValueError("S3 audit event exceeds the size limit")
    entry_id = json.loads(body)["entry_id"]
    conn.execute(
        _outbox.insert().values(
            stream=stream,
            destination=destination,
            entry_id=entry_id,
            body=body,
            created_at=now_utc(),
        )
    )


def pending(engine: Engine, stream: str, *, destination: str | None = None) -> int:
    """How many staged events of ``stream`` still wait for publication."""
    from sqlalchemy import func

    with engine.connect() as conn:
        stmt = select(func.count()).select_from(_outbox).where(_outbox.c.stream == stream)
        if destination is not None:
            stmt = stmt.where(_outbox.c.destination == destination)
        return conn.execute(stmt).scalar_one()


def flush(engine: Engine, log: AuditLog, *, limit: int = 1000) -> int:
    """Publish up to ``limit`` staged events of ``log``'s stream, oldest first.

    Each event is written to S3 and only then removed from the outbox, one short transaction per
    batch read and per delete; concurrent relays are safe because the write is idempotent.
    """
    from ...prepared import PreparedEvent, decode_prepared
    from .store import S3Storage

    stream = log.storage.stream
    if not isinstance(log.storage, S3Storage):
        raise ValueError("this storage does not use a transactional outbox")
    destination = log.storage.outbox_destination
    after = 0
    published = 0
    failed = []
    remaining = limit
    while remaining > 0:
        with engine.connect() as conn:
            rows = conn.execute(
                select(_outbox.c.id, _outbox.c.entry_id, _outbox.c.body, _outbox.c.destination)
                .where(
                    _outbox.c.stream == stream,
                    _outbox.c.id > after,
                    (_outbox.c.destination == destination) | _outbox.c.destination.is_(None),
                )
                .order_by(_outbox.c.id)
                .limit(min(32, remaining))
            ).all()
        if not rows:
            break
        for row in rows:
            after = row.id
            try:
                prepared = PreparedEvent(row.body)
                if (
                    row.destination != destination
                    or decode_prepared(prepared)["entry_id"] != row.entry_id
                ):
                    raise ValueError("unbound or inconsistent outbox row")
                log.write(prepared)
            except ValueError:
                failed.append(row.id)
                continue
            with transaction(engine) as conn:
                # SQLite may have reused this id after another relay removed our event.
                result = conn.execute(
                    delete(_outbox).where(
                        _outbox.c.id == row.id,
                        _outbox.c.entry_id == row.entry_id,
                        _outbox.c.destination == destination,
                        _outbox.c.body == row.body,
                        _outbox.c.stream == stream,
                    )
                )
                published += result.rowcount
                remaining -= 1
    if failed:
        raise ValueError(f"unpublishable audit outbox rows retained for repair: {failed}")
    return published


class OutboxLoop(InterruptiblePoller):
    """Optional background relay: publish staged events on a timer."""

    def __init__(
        self,
        log: AuditLog,
        engine: Engine,
        interval: float = 5.0,
        on_error: Callable[[BaseException], None] | None = None,
    ) -> None:
        super().__init__(interval, name="audit-s3-outbox", on_error=on_error)
        self.log = log
        self.engine = engine

    def poll(self) -> Any:
        return flush(self.engine, self.log)
