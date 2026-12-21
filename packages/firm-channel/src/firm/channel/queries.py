"""Read-only queries over the channel (pub/sub) buffer (SQLAlchemy only — no heavy deps).

``channel_stats`` / ``channel_top`` / ``channel_recent`` / ``channel_messages`` /
``channel_message_count`` / ``channel_last_message_at`` / ``channel_hourly`` /
``channel_filter_messages`` / ``channel_filter_count`` / ``channel_search`` are a supported read
surface — the dashboard (firm-ui) builds on it, and so can your own dashboards, exporters, or
health checks. Changing their signatures is a breaking change.

All take a live ``Connection``; the listings return plain dicts. Channel names and payloads come
back as the raw ``bytes`` they were stored as (never a lossy decode): a payload is arbitrary
bytes, so rendering it as text is the caller's decision.

Input contract: a negative ``limit``/``offset`` raises ``ValueError``.
"""

from __future__ import annotations

import itertools
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import case, func, select
from sqlalchemy.engine import Connection

from . import schema
from .keys import channel_hash

_messages = schema.messages


def _check_window(limit: int, offset: int) -> None:
    """Reject a negative page window before it reaches SQL — the backends disagree about what a
    negative LIMIT/OFFSET means (SQLite reads a negative limit as "no limit"), so it is a caller
    bug worth naming rather than a silently different result set."""
    if limit < 0:
        raise ValueError(f"limit must be >= 0, got {limit}")
    if offset < 0:
        raise ValueError(f"offset must be >= 0, got {offset}")


def channel_stats(conn: Connection) -> dict[str, int]:
    """Buffered message count and how many distinct channels they span."""
    total = conn.execute(select(func.count()).select_from(_messages)).scalar() or 0
    distinct = (
        conn.execute(select(func.count(func.distinct(_messages.c.channel_hash)))).scalar() or 0
    )
    return {"messages": total, "channels": distinct}


def channel_top(conn: Connection, limit: int = 25, offset: int = 0) -> list[dict[str, Any]]:
    """A page of the busiest channels, most messages first. ``channel`` is ``bytes``; ``count``
    is that channel's buffered messages and ``last`` its newest ``created_at``."""
    _check_window(limit, offset)
    rows = conn.execute(
        select(
            _messages.c.channel,
            func.count().label("n"),
            func.max(_messages.c.created_at).label("last"),
        )
        .group_by(_messages.c.channel)
        # channel as tiebreaker: count-only ordering lets tied rows repeat/vanish across
        # pages (audit_search uses an id tiebreaker for the same reason)
        .order_by(func.count().desc(), _messages.c.channel)
        .limit(limit)
        .offset(offset)
    ).all()
    # bytes(...) normalizes the driver's binary type (MySQL hands back a memoryview) so the
    # contract is the same on every backend.
    return [{"channel": bytes(r.channel), "count": r.n, "last": r.last} for r in rows]


def channel_recent(conn: Connection, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
    """A page of the most recently buffered messages, newest first. ``channel`` and ``payload``
    are ``bytes``."""
    _check_window(limit, offset)
    rows = conn.execute(
        select(_messages.c.id, _messages.c.channel, _messages.c.payload, _messages.c.created_at)
        .order_by(_messages.c.id.desc())
        .limit(limit)
        .offset(offset)
    ).all()
    return [
        {
            "id": r.id,
            "channel": bytes(r.channel),
            "payload": bytes(r.payload),
            "created_at": r.created_at,
        }
        for r in rows
    ]


def _on_channel(channel: bytes) -> Any:
    """Rows of one channel: the indexed hash narrows, the name settles a hash collision."""
    return (_messages.c.channel_hash == channel_hash(channel)) & (_messages.c.channel == channel)


def channel_messages(
    conn: Connection, channel: bytes, limit: int = 50, offset: int = 0
) -> list[dict[str, Any]]:
    """A page of one channel's buffered messages, newest first — :func:`channel_recent` narrowed
    to ``channel`` (its exact name, as ``bytes``)."""
    _check_window(limit, offset)
    rows = conn.execute(
        select(_messages.c.id, _messages.c.channel, _messages.c.payload, _messages.c.created_at)
        .where(_on_channel(channel))
        .order_by(_messages.c.id.desc())
        .limit(limit)
        .offset(offset)
    ).all()
    return [
        {
            "id": r.id,
            "channel": bytes(r.channel),
            "payload": bytes(r.payload),
            "created_at": r.created_at,
        }
        for r in rows
    ]


def channel_message_count(conn: Connection, channel: bytes) -> int:
    """How many messages ``channel`` has buffered."""
    return (
        conn.execute(
            select(func.count()).select_from(_messages).where(_on_channel(channel))
        ).scalar()
        or 0
    )


def channel_hourly(conn: Connection, now: datetime, hours: int = 24) -> list[int]:
    """Messages buffered in each of the last ``hours`` hours ending at ``now``, oldest hour first.
    One pass over the ``created_at`` index; messages already trimmed are not counted."""
    if hours < 1:
        raise ValueError(f"hours must be >= 1, got {hours}")
    edges = [now - timedelta(hours=hours - i) for i in range(hours + 1)]
    buckets = [
        func.coalesce(
            func.sum(
                case(
                    (
                        (_messages.c.created_at >= lo)
                        # The newest hour takes everything up to "now" and the odd row past it.
                        & ((_messages.c.created_at < hi) if i < hours - 1 else True),
                        1,
                    ),
                    else_=0,
                )
            ),
            0,
        )
        for i, (lo, hi) in enumerate(itertools.pairwise(edges))
    ]
    row = conn.execute(select(*buckets).where(_messages.c.created_at >= edges[0])).one()
    return [int(n) for n in row]


def channel_last_message_at(conn: Connection) -> datetime | None:
    """When the newest buffered message was written, or ``None`` when the buffer is empty."""
    return conn.execute(select(func.max(_messages.c.created_at))).scalar()


# -- filtered reads: one channel and/or a sent-time range, plus a bounded payload search --------

#: How many messages :func:`channel_search` looks at by default (newest first).
SEARCH_SCAN_LIMIT = 1000


def _matching(channel: bytes | None, since: datetime | None, until: datetime | None) -> list[Any]:
    """WHERE clauses for the filtered reads. The time range is half-open on ``created_at``
    (``since`` inclusive, ``until`` exclusive) so adjacent ranges never count a row twice."""
    clauses: list[Any] = []
    if channel is not None:
        clauses.append(_on_channel(channel))
    if since is not None:
        clauses.append(_messages.c.created_at >= since)
    if until is not None:
        clauses.append(_messages.c.created_at < until)
    return clauses


def _message_dicts(rows: Any) -> list[dict[str, Any]]:
    return [
        {
            "id": r.id,
            "channel": bytes(r.channel),
            "payload": bytes(r.payload),
            "created_at": r.created_at,
        }
        for r in rows
    ]


def channel_filter_messages(
    conn: Connection,
    *,
    channel: bytes | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[dict[str, Any]]:
    """A page of buffered messages, newest first, narrowed to ``channel`` (its exact name, as
    ``bytes``) and/or sent at or after ``since`` and before ``until`` (naive UTC). With no
    filter it is :func:`channel_recent`. The channel narrows on its hash index and the time range
    on the ``created_at`` index."""
    _check_window(limit, offset)
    rows = conn.execute(
        select(_messages.c.id, _messages.c.channel, _messages.c.payload, _messages.c.created_at)
        .where(*_matching(channel, since, until))
        .order_by(_messages.c.id.desc())
        .limit(limit)
        .offset(offset)
    ).all()
    return _message_dicts(rows)


def channel_filter_count(
    conn: Connection,
    *,
    channel: bytes | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> int:
    """How many buffered messages :func:`channel_filter_messages` would page through."""
    return (
        conn.execute(
            select(func.count()).select_from(_messages).where(*_matching(channel, since, until))
        ).scalar()
        or 0
    )


def channel_search(
    conn: Connection,
    needle: bytes,
    *,
    channel: bytes | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    scan: int = SEARCH_SCAN_LIMIT,
    limit: int = 50,
    offset: int = 0,
) -> dict[str, Any]:
    """Messages whose payload contains ``needle`` (exact, case-sensitive bytes), newest first.

    Payloads are binary and have no index a substring could use, so this is deliberately
    bounded: it reads the payloads of only the newest ``scan`` messages that pass the
    ``channel`` / ``since`` / ``until`` filters (as in :func:`channel_filter_messages`) and
    matches them in Python, which behaves the same on every backend. The cost is at most
    ``scan`` payloads read per call, however big the table is.

    Returns ``messages`` (the requested page of matches), ``matches`` (how many of the scanned
    messages matched), ``scanned`` (how many were read) and ``complete``: ``False`` when more
    messages passed the filters than ``scan`` allowed, so older matches may exist."""
    _check_window(limit, offset)
    if not needle:
        raise ValueError("needle must not be empty")
    if scan < 1:
        raise ValueError(f"scan must be >= 1, got {scan}")
    candidates = (
        select(_messages.c.id, _messages.c.payload)
        .where(*_matching(channel, since, until))
        .order_by(_messages.c.id.desc())
        # One row past the bound tells "exactly scan" apart from "more than scan".
        .limit(scan + 1)
        .execution_options(yield_per=200)
    )
    hits: list[int] = []
    scanned = 0
    complete = True
    result = conn.execute(candidates)
    try:
        for row in result:
            if scanned == scan:
                complete = False
                break
            scanned += 1
            # bytes(...): MySQL hands binary columns back as memoryview.
            if needle in bytes(row.payload):
                hits.append(row.id)
    finally:
        result.close()  # a streamed cursor left half-read would hold the connection
    page = hits[offset : offset + limit]
    rows = (
        conn.execute(
            select(_messages.c.id, _messages.c.channel, _messages.c.payload, _messages.c.created_at)
            .where(_messages.c.id.in_(page))
            .order_by(_messages.c.id.desc())
        ).all()
        if page
        else []
    )
    return {
        "messages": _message_dicts(rows),
        "matches": len(hits),
        "scanned": scanned,
        "complete": complete,
    }
