"""Resolves which parts (queue / cache / channel / audit) the dashboard can show, and holds their
engines.

A part is enabled only if its primary table exists in the database configured for it, so the same
``firm-ui`` works against one shared database or several separate ones — pass `--database-url`
for the common case, or per-part `--queue-url` / `--cache-url` / `--channel-url` / `--audit-url`
to split them.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from firm.audit import AuditLog
    from firm.audit.archive import Archive
    from firm.cache import S3Cache
    from firm.channel import S3Channel
    from firm.queue import S3Queue

from sqlalchemy import Engine, inspect
from sqlalchemy.exc import SQLAlchemyError

from firm._core.config import Runtime, Settings
from firm._core.database import create_engine_for
from firm.audit import schema as audit_schema
from firm.cache import schema as cache_schema
from firm.channel import schema as channel_schema
from firm.queue import schema as queue_schema

# Probe names come from the owning schemas, not string literals: a table rename must fail
# loudly here (import/attribute error), never silently disable a dashboard part.
_QUEUE_TABLE = queue_schema.jobs.name
_CACHE_TABLE = cache_schema.entries.name
_CHANNEL_TABLE = channel_schema.messages.name
_AUDIT_TABLE = audit_schema.audit_events.name


class DashboardConnectionError(RuntimeError):
    """A configured database could not be reached or inspected. Raised instead of treating the
    part as "not configured": the operator explicitly passed this URL, so a bad password or an
    unreachable host must not read as a dashboard that quietly starts without that tab."""


def _has_table(engine: Engine, table: str) -> bool:
    """Whether ``table`` exists — the "part enabled" probe. Only a successful inspection may
    answer False; a connection/inspection failure raises :class:`DashboardConnectionError`."""
    try:
        return table in inspect(engine).get_table_names()
    except SQLAlchemyError as exc:
        url = engine.url.render_as_string(hide_password=True)
        raise DashboardConnectionError(f"cannot inspect database at {url}: {exc}") from exc


@dataclass
class Dashboard:
    queue: Runtime | None = None
    cache: Engine | None = None
    channel: Engine | None = None
    audit: Engine | None = None
    audit_s3: AuditLog | None = None
    audit_archive: Archive | None = None
    queue_s3: S3Queue | None = None
    cache_s3: S3Cache | None = None
    channel_s3: S3Channel | None = None

    @property
    def parts(self) -> list[str]:
        names = []
        if self.queue is not None:
            names.append("queue")
        if self.cache is not None:
            names.append("cache")
        if self.channel is not None:
            names.append("channel")
        if self.audit is not None or self.audit_s3 is not None or self.audit_archive is not None:
            names.append("audit")
        if self.s3_sources:
            names.append("s3")
        return names

    @property
    def s3_sources(self) -> dict[str, S3Queue | S3Cache | S3Channel]:
        return {
            key: source
            for key, source in (
                ("queue", self.queue_s3),
                ("cache", self.cache_s3),
                ("channels", self.channel_s3),
            )
            if source is not None
        }

    def close(self) -> None:
        if self.queue is not None:
            self.queue.reset()
        for source in (self.audit_s3, self.audit_archive, *self.s3_sources.values()):
            if source is not None:
                with contextlib.suppress(Exception):
                    source.close()
        for engine in (self.cache, self.channel, self.audit):
            if engine is not None:
                with contextlib.suppress(Exception):
                    engine.dispose()


def _engine_if_table(url: str | None, table: str) -> Engine | None:
    if not url:
        return None
    engine = create_engine_for(url)
    try:
        if _has_table(engine, table):
            return engine
    except DashboardConnectionError:
        engine.dispose()
        raise
    engine.dispose()
    return None


def build_dashboard(
    *,
    database_url: str | None = None,
    queue_url: str | None = None,
    cache_url: str | None = None,
    channel_url: str | None = None,
    audit_url: str | None = None,
    audit_s3: AuditLog | None = None,
    queue_s3: S3Queue | None = None,
    cache_s3: S3Cache | None = None,
    channel_s3: S3Channel | None = None,
    audit_archive: Archive | None = None,
) -> Dashboard:
    dash = Dashboard(
        channel_s3=channel_s3,
        cache_s3=cache_s3,
        queue_s3=queue_s3,
        audit_s3=audit_s3,
        audit_archive=audit_archive,
    )

    queue_resolved = queue_url or database_url
    if queue_resolved:
        runtime = Runtime(Settings(database_url=queue_resolved))
        try:
            has_queue = _has_table(runtime.engine, _QUEUE_TABLE)
        except DashboardConnectionError:
            runtime.reset()
            raise
        if has_queue:
            dash.queue = runtime
        else:
            runtime.reset()

    dash.cache = _engine_if_table(cache_url or database_url, _CACHE_TABLE)
    dash.channel = _engine_if_table(channel_url or database_url, _CHANNEL_TABLE)
    dash.audit = _engine_if_table(audit_url or database_url, _AUDIT_TABLE)
    return dash
