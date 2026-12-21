"""Read-only queries over the cache store (SQLAlchemy only — no heavy deps).

``cache_stats`` / ``cache_recent`` / ``cache_entries`` / ``cache_count`` / ``cache_scan`` /
``cache_oldest_created_at`` are a supported read surface — the dashboard (firm-ui) builds on it,
and so can your own dashboards, exporters, or health checks. Changing their signatures is a
breaking change.

Cost: only ``byte_size`` (and ``key_hash``) are indexed. A size range is an index range, so
``cache_entries`` / ``cache_count`` filter by size exactly. The key and ``created_at`` have no
usable index, so a prefix, substring or age filter could only be answered by reading every row;
``cache_scan`` bounds that work to a window of the largest entries instead and says whether the
window held them all.

All take a live ``Connection``; the listings return plain dicts. Keys come back as the raw
``bytes`` they were stored as (never a lossy decode): a cache key is arbitrary bytes, so rendering
it as text is the caller's decision.

Input contract: a negative ``limit``/``offset`` raises ``ValueError``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import ColumnElement, func, select
from sqlalchemy.engine import Connection

from . import schema
from .estimate import entry_count, estimate_size

_entries = schema.entries


def _check_window(limit: int, offset: int) -> None:
    """Reject a negative page window before it reaches SQL — the backends disagree about what a
    negative LIMIT/OFFSET means (SQLite reads a negative limit as "no limit"), so it is a caller
    bug worth naming rather than a silently different result set."""
    if limit < 0:
        raise ValueError(f"limit must be >= 0, got {limit}")
    if offset < 0:
        raise ValueError(f"offset must be >= 0, got {offset}")


def cache_stats(conn: Connection) -> dict[str, int]:
    """Entry count plus the sampled total size (see :mod:`.estimate`)."""
    return {"entries": entry_count(conn), "estimated_size": estimate_size(conn)}


def cache_recent(conn: Connection, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
    """A page of the most recently written entries, newest first. ``key`` is ``bytes``; the
    value itself is never read (it may be large, encoded, or encrypted)."""
    _check_window(limit, offset)
    rows = conn.execute(
        select(_entries.c.id, _entries.c.key, _entries.c.byte_size, _entries.c.created_at)
        .order_by(_entries.c.id.desc())
        .limit(limit)
        .offset(offset)
    ).all()
    # bytes(...) normalizes the driver's binary type (MySQL hands back a memoryview) so the
    # contract is the same on every backend.
    return [
        {"id": r.id, "key": bytes(r.key), "byte_size": r.byte_size, "created_at": r.created_at}
        for r in rows
    ]


#: The orders :func:`cache_entries` can list in. Both are index-backed: ``created`` follows the
#: primary key (entries are written in id order), ``size`` the ``byte_size`` index.
CACHE_SORTS = ("created", "size")


def _check_sort(sort: str) -> None:
    if sort not in CACHE_SORTS:
        raise ValueError(f"sort must be one of {CACHE_SORTS}, got {sort!r}")


def _size_range(min_byte_size: int | None, max_byte_size: int | None) -> list[ColumnElement[bool]]:
    """``min_byte_size <= byte_size < max_byte_size``; either bound may be omitted."""
    clauses: list[ColumnElement[bool]] = []
    if min_byte_size is not None:
        clauses.append(_entries.c.byte_size >= min_byte_size)
    if max_byte_size is not None:
        clauses.append(_entries.c.byte_size < max_byte_size)
    return clauses


def _row(r: Any) -> dict[str, Any]:
    # bytes(...) normalizes the driver's binary type (MySQL hands back a memoryview).
    return {"id": r.id, "key": bytes(r.key), "byte_size": r.byte_size, "created_at": r.created_at}


def cache_entries(
    conn: Connection,
    limit: int = 50,
    offset: int = 0,
    *,
    sort: str = "created",
    descending: bool = True,
    min_byte_size: int | None = None,
    max_byte_size: int | None = None,
) -> list[dict[str, Any]]:
    """A page of entries ordered by ``sort`` (one of :data:`CACHE_SORTS`): newest or oldest
    first, or largest or smallest first. Same rows as :func:`cache_recent`; an unknown ``sort``
    raises ``ValueError``. ``min_byte_size`` (inclusive) / ``max_byte_size`` (exclusive) narrow
    it to a size range, which the ``byte_size`` index serves."""
    _check_window(limit, offset)
    _check_sort(sort)
    columns = [_entries.c.byte_size, _entries.c.id] if sort == "size" else [_entries.c.id]
    rows = conn.execute(
        select(_entries.c.id, _entries.c.key, _entries.c.byte_size, _entries.c.created_at)
        .where(*_size_range(min_byte_size, max_byte_size))
        .order_by(*(c.desc() if descending else c.asc() for c in columns))
        .limit(limit)
        .offset(offset)
    ).all()
    return [_row(r) for r in rows]


def cache_count(
    conn: Connection, *, min_byte_size: int | None = None, max_byte_size: int | None = None
) -> int:
    """How many entries fall in the size range (all of them without bounds) — the total that
    pages :func:`cache_entries` with the same bounds."""
    return int(
        conn.execute(
            select(func.count())
            .select_from(_entries)
            .where(*_size_range(min_byte_size, max_byte_size))
        ).scalar()
        or 0
    )


#: How many of the largest entries :func:`cache_scan` reads by default.
CACHE_SCAN_WINDOW = 1000


def _utc_naive(value: datetime) -> datetime:
    """Stored timestamps are naive UTC; an aware bound or driver value is converted to match."""
    return value.astimezone(UTC).replace(tzinfo=None) if value.tzinfo is not None else value


def cache_scan(
    conn: Connection,
    limit: int = 50,
    offset: int = 0,
    *,
    sort: str = "created",
    descending: bool = True,
    prefix: bytes | None = None,
    contains: bytes | None = None,
    created_after: datetime | None = None,
    created_before: datetime | None = None,
    min_byte_size: int | None = None,
    max_byte_size: int | None = None,
    window: int = CACHE_SCAN_WINDOW,
) -> dict[str, Any]:
    """Filter entries on what no index covers — the key's leading bytes (``prefix``), a byte
    substring of the key (``contains``, case-sensitive), and ``created_after`` (inclusive) /
    ``created_before`` (exclusive) — within a bounded window: the ``window`` largest entries in
    the size range, read through the ``byte_size`` index. Matching happens on the raw key
    bytes, so it behaves the same on every backend.

    Returns ``entries`` (the requested page of matches, ordered like :func:`cache_entries`),
    ``matches`` (how many entries in the window match), ``scanned`` (how many were read) and
    ``complete`` — ``False`` when the size range holds more entries than the window, so entries
    outside it were not searched. A negative ``window`` raises ``ValueError``."""
    _check_window(limit, offset)
    _check_sort(sort)
    if window < 0:
        raise ValueError(f"window must be >= 0, got {window}")
    # One row past the window tells "exactly full" apart from "more were left unread".
    rows = conn.execute(
        select(_entries.c.id, _entries.c.key, _entries.c.byte_size, _entries.c.created_at)
        .where(*_size_range(min_byte_size, max_byte_size))
        .order_by(_entries.c.byte_size.desc(), _entries.c.id.desc())
        .limit(window + 1)
    ).all()
    complete = len(rows) <= window
    scanned = [_row(r) for r in rows[:window]]
    after = _utc_naive(created_after) if created_after is not None else None
    before = _utc_naive(created_before) if created_before is not None else None

    def keep(entry: dict[str, Any]) -> bool:
        key: bytes = entry["key"]
        if prefix is not None and not key.startswith(prefix):
            return False
        if contains is not None and contains not in key:
            return False
        created = _utc_naive(entry["created_at"])
        if after is not None and created < after:
            return False
        return before is None or created < before

    matched = [e for e in scanned if keep(e)]
    if sort == "size":
        matched.sort(key=lambda e: (e["byte_size"], e["id"]), reverse=descending)
    else:
        matched.sort(key=lambda e: e["id"], reverse=descending)
    return {
        "entries": matched[offset : offset + limit],
        "matches": len(matched),
        "scanned": len(scanned),
        "complete": complete,
    }


def cache_oldest_created_at(conn: Connection) -> datetime | None:
    """When the oldest entry still in the cache was written, or ``None`` when it is empty. Read
    from the lowest id (the next entry FIFO eviction would take), so it needs no scan."""
    return conn.execute(
        select(_entries.c.created_at).order_by(_entries.c.id.asc()).limit(1)
    ).scalar()
