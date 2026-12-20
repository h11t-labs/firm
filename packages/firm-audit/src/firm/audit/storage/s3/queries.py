"""The :mod:`firm.audit.queries` read surface, over an :class:`~firm.audit.s3.AuditLog`.

Every function here has the same name, arguments and result shape as its SQL counterpart, with
the log in place of the connection, so a dashboard renders an S3 log exactly like a SQL one.
The integrity half (``row_integrity_context``, ``verify_status_row``, ``integrity_config``) reads
the same records the shared verifier writes; ``audit_seal_counts`` and ``audit_archive_counts``
have no cheap answer here and return ``None``; ``row_status``/``integrity_state`` are re-exported
unchanged because they are pure.

Membership comes from published coordinates and the current event listing.
Ordinary cold queries read projected fields before fetching selected payloads.
"""

from __future__ import annotations

from collections import Counter
from contextlib import AbstractContextManager
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any

from ...events import Reference, target
from ...queries import (
    DEFAULT_SORT,
    SORT_COLUMNS,
    IntegrityConfig,
    IntegrityState,
    _check_window,
    _day_edges,
    _halves,
    _naive_utc,
    _parse_affected,
    integrity_state,
    row_status,
)
from .codec import _when
from .indexes import SearchEntry
from .store import S3Storage, row_dict

if TYPE_CHECKING:
    from ...log import AuditLog

__all__ = [
    "DEFAULT_SORT",
    "SORT_COLUMNS",
    "SORT_WINDOW",
    "IntegrityConfig",
    "IntegrityState",
    "audit_actions",
    "audit_archive_counts",
    "audit_count",
    "audit_daily",
    "audit_detail",
    "audit_seal_counts",
    "audit_search",
    "audit_stats",
    "integrity_config",
    "integrity_state",
    "row_integrity_context",
    "row_status",
    "verify_status_row",
]

#: Retained for callers importing the old limit. Search now covers every match.
SORT_WINDOW = 10_000


def _storage(log: AuditLog) -> S3Storage:
    if not isinstance(log.storage, S3Storage):
        raise ValueError("S3 queries require an AuditLog with S3Storage")
    return log.storage


def dashboard_snapshot(log: AuditLog) -> AbstractContextManager[None]:
    """Reuse the search scan only while rendering a single dashboard request."""
    return _storage(log).index.snapshot()


def _event(row: dict[str, Any]) -> dict[str, Any]:
    return row_dict(row) | {"row_mac": row.get("row_mac")}


def audit_stats(log: AuditLog) -> dict[str, Any]:
    """Log-wide totals: recorded ``events``, distinct ``actions``, and ``last_event_at``."""
    return _storage(log).index.catalog().stats()


#: Pages :func:`audit_daily` will read beyond the catalog's summaries before giving up.
DAILY_PAGE_READS = 16


def _utc_day(value: datetime | str) -> date:
    when = datetime.fromisoformat(value) if isinstance(value, str) else value
    return (when.replace(tzinfo=UTC) if when.tzinfo is None else when.astimezone(UTC)).date()


def audit_daily(log: AuditLog, now: datetime, days: int = 7) -> list[dict[str, Any]] | None:
    """Events recorded on each of the last ``days`` UTC calendar days (see the SQL helper).

    A page whose events all fall on one day is counted from its catalog summary; only a page
    that spans a midnight is read. ``None`` when more than :data:`DAILY_PAGE_READS` pages
    would have to be read, so a caller shows no chart rather than wait on the bucket."""
    edges = _day_edges(now, days)
    first = edges[0].date()
    catalog = _storage(log).index.catalog()
    counts: Counter[date] = Counter()
    reads = 0
    for number, summary in catalog.summary.items():
        if not summary.count or _utc_day(summary.latest) < first:
            continue
        earliest, latest = _utc_day(summary.earliest), _utc_day(summary.latest)
        if earliest == latest:
            counts[earliest] += summary.count
            continue
        if number not in catalog.pages:
            reads += 1
            if reads > DAILY_PAGE_READS:
                return None
        counts.update(_utc_day(entry.created_at) for entry in catalog.page(number))
    return [{"day": edge.date(), "count": counts[edge.date()]} for edge in edges[:-1]]


def audit_actions(log: AuditLog, limit: int = 10) -> list[dict[str, Any]]:
    """The ``limit`` most recorded actions (see the SQL helper), from the catalog's page
    summaries. ``last_event_at`` is always ``None``: the summaries do not keep it per action."""
    _check_window(limit, 0)
    counts: Counter[str] = Counter()
    for summary in _storage(log).index.catalog().summary.values():
        counts.update(summary.actions)
    ranked = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:limit]
    return [{"action": a, "count": n, "last_event_at": None} for a, n in ranked]


def audit_seal_counts(log: AuditLog, ctx: dict[str, Any]) -> dict[str, int] | None:
    """Always ``None``: the index keeps no protection class per event, and counting them would
    mean reading every event. Present so a caller can ask either storage the same question."""
    return None


def audit_archive_counts(log: AuditLog, **_: Any) -> dict[str, Any] | None:
    """Always ``None``: telling archived events apart needs a listing of every event object,
    too slow for a page that refreshes. Present so a caller can ask either storage the same
    question; ``firm-audit archive run-s3 --status`` scans for the full answer."""
    return None


def _filters(
    *,
    action: str | None,
    subject: Reference,
    subject_type: str | None,
    subject_id: Any | None,
    actor: Reference,
    actor_type: str | None,
    actor_id: Any | None,
    related_to: Reference = None,
    correlation_id: str | None,
) -> dict[str, str]:
    subject_type, subject_id = _halves("subject", subject, subject_type, subject_id)
    actor_type, actor_id = _halves("actor", actor, actor_type, actor_id)
    values = {
        "action": action,
        "subject_type": subject_type,
        "subject_id": subject_id,
        "actor_type": actor_type,
        "actor_id": actor_id,
        "correlation_id": correlation_id,
    }
    if related_to is not None:
        values["related_type"], values["related_id"] = target(related_to)
    return {
        name: str.__str__(value) if isinstance(value, str) else str(value)
        for name, value in values.items()
        if value is not None
    }


def audit_count(
    log: AuditLog,
    *,
    action: str | None = None,
    subject: Reference = None,
    subject_type: str | None = None,
    subject_id: Any | None = None,
    actor: Reference = None,
    actor_type: str | None = None,
    actor_id: Any | None = None,
    related_to: Reference = None,
    correlation_id: str | None = None,
    archived: bool | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> int:
    """The number of events matching these filters (see :func:`audit_search`). A time range
    reads only the index pages that straddle one of its edges."""
    wanted = _filters(
        action=action,
        subject=subject,
        subject_type=subject_type,
        subject_id=subject_id,
        actor=actor,
        actor_type=actor_type,
        actor_id=actor_id,
        related_to=related_to,
        correlation_id=correlation_id,
    )
    return (
        _storage(log)
        .index.catalog()
        .count(wanted, archived=archived, since=_naive_utc(since), until=_naive_utc(until))
    )


def audit_search(
    log: AuditLog,
    *,
    action: str | None = None,
    subject: Reference = None,
    subject_type: str | None = None,
    subject_id: Any | None = None,
    actor: Reference = None,
    actor_type: str | None = None,
    actor_id: Any | None = None,
    related_to: Reference = None,
    correlation_id: str | None = None,
    sort: str = DEFAULT_SORT,
    dir: str = "desc",
    limit: int = 25,
    offset: int = 0,
    include_archive: bool = False,
    archived: bool | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> list[dict[str, Any]]:
    """One page of matching events, as dicts (the ``history()`` shape plus ``row_mac``), with
    :func:`firm.audit.queries.audit_search`'s sort, tiebreak (id descending) and
    ``since <= created_at < until`` rules."""
    _check_window(limit, offset)
    since, until = _naive_utc(since), _naive_utc(until)
    wanted = _filters(
        action=action,
        subject=subject,
        subject_type=subject_type,
        subject_id=subject_id,
        actor=actor,
        actor_type=actor_type,
        actor_id=actor_id,
        related_to=related_to,
        correlation_id=correlation_id,
    )
    if sort not in SORT_COLUMNS:
        sort = DEFAULT_SORT
    if dir not in {"asc", "desc"}:
        dir = "desc"
    if limit == 0:
        return []
    storage = _storage(log)
    refs = storage.index.catalog().select(
        wanted, sort, dir == "desc", offset, limit, archived=archived, since=since, until=until
    )
    rows = [
        row
        for row in storage.iter_events(refs)
        if SearchEntry.matches_row(row, wanted, since, until)
    ]
    return _events(storage, rows, include_archive)


def _events(
    storage: S3Storage, rows: list[dict[str, Any]], include_archive: bool
) -> list[dict[str, Any]]:
    result = [_event(row) for row in rows]
    if include_archive and rows:
        with storage.connect() as view:
            confirmed = view.archived_page(rows)
        for event in result:
            event["archived"] = event["id"] in confirmed
    return result


def audit_detail(
    log: AuditLog, event_id: int, *, include_archive: bool = False
) -> dict[str, Any] | None:
    """One event by id, plus ``row_mac``, or ``None`` when no such event exists."""
    row = _storage(log).read_row(event_id)
    return None if row is None else _events(_storage(log), [row], include_archive)[0]


def verify_status_row(log: AuditLog) -> dict[str, Any] | None:
    """The verify-status record the shared verifier writes, as the SQL helper returns it."""
    status = _storage(log).status()
    if status is None or "outcome" not in status:
        return None

    def when(name: str) -> datetime | None:
        value = status.get(name)
        return datetime.fromisoformat(value) if isinstance(value, str) else None

    return {
        "ran_at": when("ran_at"),
        "outcome": status.get("outcome"),
        "ok_count": status.get("ok_count", 0),
        "warning_count": status.get("warning_count", 0),
        "unprotected_count": status.get("unprotected_count", 0),
        "tampered_count": status.get("tampered_count", 0),
        "error_message": status.get("error_message"),
        "last_full_coverage_at": when("last_full_coverage_at"),
        "newest_anchor_at": when("newest_anchor_at"),
        "anchor_configured": bool(status.get("anchor_configured")),
        "unsealed_tail_count": status.get("unsealed_tail_count", 0),
        "unsealed_tail_oldest_at": when("unsealed_tail_oldest_at"),
        "affected_identifiers": status.get("affected_identifiers"),
        "duration_seconds": status.get("duration_seconds"),
    }


def row_integrity_context(log: AuditLog) -> dict[str, Any]:
    """The signals :func:`row_status` needs (see the SQL helper of the same name)."""
    storage = _storage(log)
    keys, _ = storage.store.list_keys(storage.layout.seals + "s-", limit=1)
    latest = keys[0] if keys else None
    last = _seal(log, latest) if latest else {}
    max_to = last.get("to_id")
    if type(max_to) is not int:
        max_to = 0
    status = verify_status_row(log)
    affected = status["affected_identifiers"] if status else None
    tampered_ids, truncated = _parse_affected(affected)
    return {
        "active": bool(keys)
        or status is not None
        or bool(storage.store.list_keys(storage.layout.seals, limit=1)[0]),
        "max_sealed_to_id": max_to,
        "tampered_ids": tampered_ids,
        "tampered_truncated": bool(status and status["outcome"] == "tampered" and truncated),
    }


def integrity_config(log: AuditLog, *, key_configured: bool) -> IntegrityConfig:
    """Whether integrity is switched on (sealing state from the signed activation record)."""
    key = _storage(log).layout.seal("activation", None, 0)
    since = _when(_seal(log, key).get("sealed_at"))
    return IntegrityConfig(
        key_configured=key_configured, sealing_active=since is not None, sealing_since=since
    )


def _seal(log: AuditLog, key: str) -> dict[str, Any]:
    """Dashboard summary only. The verifier still walks and validates every seal."""
    import json

    try:
        value = json.loads(_storage(log).store.read(key)[0])
    except (FileNotFoundError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}
