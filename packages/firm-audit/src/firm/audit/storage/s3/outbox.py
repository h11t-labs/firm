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

if TYPE_CHECKING:
    from ...log import AuditLog

_outbox = schema.s3_outbox


def create_outbox(bind: Engine | Connection) -> None:
    """Create only the outbox table (the caller's database needs no other audit table)."""
    _outbox.create(bind, checkfirst=True)


def stage(conn: Connection, stream: str, body: str) -> None:
    """Insert one prepared event into the outbox on the caller's connection and transaction."""
    import json

    if len(body.encode()) > MAX_OBJECT_BYTES:
        raise ValueError("S3 audit event exceeds the size limit")
    entry_id = json.loads(body)["entry_id"]
    conn.execute(
        _outbox.insert().values(stream=stream, entry_id=entry_id, body=body, created_at=now_utc())
    )


def pending(engine: Engine, stream: str) -> int:
    """How many staged events of ``stream`` still wait for publication."""
    from sqlalchemy import func

    with engine.connect() as conn:
        return conn.execute(
            select(func.count()).select_from(_outbox).where(_outbox.c.stream == stream)
        ).scalar_one()


def flush(engine: Engine, log: AuditLog, *, limit: int = 1000) -> int:
    """Publish up to ``limit`` staged events of ``log``'s stream, oldest first.

    Each event is written to S3 and only then removed from the outbox, one short transaction per
    batch read and per delete; concurrent relays are safe because the write is idempotent.
    """
    from ...prepared import PreparedEvent

    stream = log.storage.stream
    if stream is None:
        raise ValueError("this storage does not use a transactional outbox")
    after = 0
    published = 0
    failed = []
    remaining = limit
    while remaining > 0:
        with engine.connect() as conn:
            rows = conn.execute(
                select(_outbox.c.id, _outbox.c.entry_id, _outbox.c.body)
                .where(_outbox.c.stream == stream, _outbox.c.id > after)
                .order_by(_outbox.c.id)
                .limit(min(32, remaining))
            ).all()
        if not rows:
            break
        for row in rows:
            after = row.id
            try:
                log.write(PreparedEvent(row.body))
            except ValueError:
                failed.append(row.id)
                continue
            with transaction(engine) as conn:
                # SQLite may have reused this id after another relay removed our event.
                result = conn.execute(
                    delete(_outbox).where(
                        _outbox.c.id == row.id,
                        _outbox.c.entry_id == row.entry_id,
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
