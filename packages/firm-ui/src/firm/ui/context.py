"""Resolves which parts (queue / cache / channel / audit) the dashboard can show, and holds their
engines.

A part is enabled only if its primary table exists in the database configured for it, so the same
``firm-ui`` works against one shared database or several separate ones — pass `--database-url`
for the common case, or per-part `--queue-url` / `--cache-url` / `--channel-url` / `--audit-url`
to split them.

The audit tab can show several logs: the default SQL log (``audit``), the default S3 log
(``audit_s3``) and any number of named ones (``audit_logs``), each a SQL engine or an S3
:class:`~firm.audit.AuditLog`. :meth:`Dashboard.audit_sources` lists them in that order.
"""

from __future__ import annotations

import contextlib
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from firm.audit.archive import Archive
    from firm.cache import S3Cache
    from firm.channel import S3Channel
    from firm.queue import S3Queue

from sqlalchemy import Engine, inspect
from sqlalchemy.exc import SQLAlchemyError

from firm._core.config import Runtime, Settings
from firm._core.database import create_engine_for
from firm.audit import AuditLog, SqlStorage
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


# A named log's name is its URL segment (``/audit/log/<name>``), so it is kept to a safe slug.
_LOG_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")


@dataclass(frozen=True)
class AuditSource:
    """One audit log the dashboard can show: its ``key`` (unique among the sources), the
    ``label`` its picker pill shows, the ``log`` to read (a SQL engine or an S3 ``AuditLog``)
    and the ``base`` path its pages live under."""

    key: str
    label: str
    log: Engine | AuditLog
    base: str

    @property
    def is_s3(self) -> bool:
        return not isinstance(self.log, Engine)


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
    audit_logs: dict[str, Engine | AuditLog] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name in self.audit_logs:
            if not _LOG_NAME.fullmatch(name):
                raise ValueError(
                    f"audit log name {name!r} must be 1-64 letters, digits, '.', '_' or '-', "
                    "starting with a letter or digit"
                )

    def audit_sources(self) -> list[AuditSource]:
        """Every audit log to show, default SQL log first, then the default S3 log, then the
        named logs in the order given."""
        sources = []
        if self.audit is not None:
            sources.append(AuditSource("", "Database", self.audit, "/audit"))
        if self.audit_s3 is not None:
            sources.append(AuditSource("s3", "S3", self.audit_s3, "/audit/s3"))
        for name, log in self.audit_logs.items():
            # Keep the original log for close(), including any maintenance threads.
            if isinstance(log, AuditLog) and isinstance(log.storage, SqlStorage):
                log = log.engine
            sources.append(AuditSource(f"log:{name}", name, log, f"/audit/log/{name}"))
        return sources

    def audit_source(self, name: str) -> AuditSource | None:
        """The named log called ``name``, or ``None``."""
        return next((s for s in self.audit_sources() if s.key == f"log:{name}"), None)

    @property
    def parts(self) -> list[str]:
        names = []
        if self.queue is not None:
            names.append("queue")
        if self.cache is not None:
            names.append("cache")
        if self.channel is not None:
            names.append("channel")
        if self.audit_sources() or self.audit_archive is not None:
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
        logs = [self.audit, self.audit_s3, *self.audit_logs.values()]
        closable = [log for log in logs if not isinstance(log, Engine)]
        for source in (*closable, self.audit_archive, *self.s3_sources.values()):
            if source is not None:
                with contextlib.suppress(Exception):
                    source.close()
        engines = [log for log in logs if isinstance(log, Engine)]
        for engine in (self.cache, self.channel, *engines):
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
    audit_logs: Mapping[str, str | Engine | AuditLog] | None = None,
) -> Dashboard:
    """Resolve the dashboard's parts. ``audit_logs`` adds named audit logs to the audit tab: each
    value is a URL, an engine or a SQL or S3 ``AuditLog``. A URL whose database has no audit
    table raises ``ValueError``: a log asked for by name is never dropped silently."""
    named: dict[str, Engine | AuditLog] = {}
    created: list[Engine] = []
    try:
        for name, value in (audit_logs or {}).items():
            if isinstance(value, str):
                engine = _engine_if_table(value, _AUDIT_TABLE)
                if engine is None:
                    raise ValueError(f"audit log {name!r}: no {_AUDIT_TABLE} table at that URL")
                created.append(engine)
                value = engine
            named[name] = value
        dash = Dashboard(
            audit_s3=audit_s3,
            audit_archive=audit_archive,
            audit_logs=named,
            queue_s3=queue_s3,
            cache_s3=cache_s3,
            channel_s3=channel_s3,
        )
    except Exception:
        for engine in created:
            engine.dispose()
        raise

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
