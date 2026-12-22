"""Read-only queries over the audit log: paginated search, per-row and deployment-wide integrity.

These functions are a supported read surface — the dashboard (firm-ui) builds on it, and so can
your own dashboards, exporters, or health checks. Changing their signatures is a breaking change.

Unlike :func:`firm.audit.events.history`, :func:`audit_search` offers pagination and column
sorting (and pairs with :func:`audit_count` for a total), so it queries ``schema.audit_events``
directly rather than going through that helper. Filters take the same dual form ``history()``
accepts.

The tail of this module (:func:`verify_status_row`, :func:`integrity_config`,
:func:`integrity_state`, :func:`row_status`) reads the single ``firm_audit_verify_status`` row the
verifier upserts and folds it into a severity a caller can present. That derivation is pure, so the
whole state table is testable without a database; how a severity is *shown* (words, colours, icons)
is entirely the caller's business.

Input contract: a negative ``limit``/``offset`` raises ``ValueError``; an unknown ``sort`` or a
``dir`` outside ``{"asc", "desc"}`` falls back to :data:`DEFAULT_SORT` / descending.
"""

from __future__ import annotations

import itertools
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import case, func, inspect, select
from sqlalchemy.engine import Connection

from .._core.clock import now_utc
from . import events, schema
from .events import Reference
from .verify import _STATUS_ID

_audits = schema.audit_events
_seals = schema.seals
_verify_status = schema.verify_status

# Sortable columns, in table order. Each maps to one or more real columns (composite for
# subject/actor, so e.g. sorting by "subject" groups same-type rows together); always a plain
# allowlist lookup, never user input reaching SQL directly.
SORT_COLUMNS: dict[str, tuple[Any, ...]] = {
    "id": (_audits.c.id,),
    "created_at": (_audits.c.created_at,),
    "action": (_audits.c.action,),
    "subject": (_audits.c.subject_type, _audits.c.subject_id),
    "actor": (_audits.c.actor_type, _audits.c.actor_id),
    "correlation_id": (_audits.c.correlation_id,),
}
DEFAULT_SORT = "created_at"


def _check_window(limit: int, offset: int) -> None:
    """Reject a negative page window before it reaches SQL — the backends disagree about what a
    negative LIMIT/OFFSET means (SQLite reads a negative limit as "no limit"), so it is a caller
    bug worth naming rather than a silently different result set."""
    if limit < 0:
        raise ValueError(f"limit must be >= 0, got {limit}")
    if offset < 0:
        raise ValueError(f"offset must be >= 0, got {offset}")


def audit_stats(conn: Connection) -> dict[str, Any]:
    """Log-wide totals: recorded ``events``, distinct ``actions``, and ``last_event_at``."""
    total = conn.execute(select(func.count()).select_from(_audits)).scalar_one()
    actions = conn.execute(
        select(func.count(func.distinct(_audits.c.action))).select_from(_audits)
    ).scalar_one()
    last_event_at = conn.execute(select(func.max(_audits.c.created_at))).scalar_one()
    return {"events": total, "actions": actions, "last_event_at": last_event_at}


def _day_edges(now: datetime, days: int) -> list[datetime]:
    """Midnight (UTC) at the start of each of the last ``days`` calendar days ending with
    ``now``'s, plus the midnight that closes today: ``days + 1`` edges, oldest first."""
    if days < 1:
        raise ValueError(f"days must be >= 1, got {days}")
    now = now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC)
    first = now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=days - 1)
    return [first + timedelta(days=i) for i in range(days + 1)]


def audit_daily(conn: Connection, now: datetime, days: int = 7) -> list[dict[str, Any]] | None:
    """Events recorded on each of the last ``days`` UTC calendar days ending with ``now``'s,
    oldest day first, as ``{"day": date, "count": int}``. One pass over the ``created_at`` index.
    Always a list here; the S3 counterpart returns ``None`` when it cannot answer cheaply."""
    # Naive UTC, as stored: an aware bound would make PostgreSQL shift it to the session's zone.
    edges = [edge.replace(tzinfo=None) for edge in _day_edges(now, days)]
    buckets = [
        func.coalesce(
            func.sum(
                case(((_audits.c.created_at >= lo) & (_audits.c.created_at < hi), 1), else_=0)
            ),
            0,
        )
        for lo, hi in itertools.pairwise(edges)
    ]
    row = conn.execute(select(*buckets).where(_audits.c.created_at >= edges[0])).one()
    return [{"day": lo.date(), "count": int(n)} for lo, n in zip(edges, row, strict=False)]


def audit_actions(conn: Connection, limit: int = 10) -> list[dict[str, Any]]:
    """The ``limit`` most recorded actions, most recorded first (ties by name), as
    ``{"action", "count", "last_event_at"}``. ``last_event_at`` is ``None`` where the storage
    cannot tell without reading every event (the S3 counterpart)."""
    _check_window(limit, 0)
    count = func.count()
    rows = conn.execute(
        select(_audits.c.action, count, func.max(_audits.c.created_at))
        .group_by(_audits.c.action)
        .order_by(count.desc(), _audits.c.action)
        .limit(limit)
    )
    return [{"action": a, "count": int(n), "last_event_at": last} for a, n, last in rows]


def audit_seal_counts(conn: Connection, ctx: dict[str, Any]) -> dict[str, int] | None:
    """How many events fall in each protection class, given :func:`row_integrity_context`:
    ``sealed`` (signed and within the newest seal), ``unsealed`` (signed, past it) and
    ``unprotected`` (no signature). ``None`` when tamper-evidence is not in use. These are
    storage facts, not a verdict: whether the log is intact is :func:`integrity_state`'s call,
    and a tampered row is still counted in the class its columns put it in."""
    if not ctx["active"]:
        return None
    signed = _audits.c.row_mac.is_not(None)
    within = _audits.c.id <= ctx["max_sealed_to_id"]

    def total(condition: Any) -> Any:
        return func.coalesce(func.sum(case((condition, 1), else_=0)), 0)

    sealed, unsealed, unprotected = conn.execute(
        select(total(signed & within), total(signed & ~within), total(~signed))
    ).one()
    return {"sealed": int(sealed), "unsealed": int(unsealed), "unprotected": int(unprotected)}


def _event_dict(row: Any) -> dict[str, Any]:
    """One event row as a dict — exactly what :func:`firm.audit.events.history` returns, plus
    ``row_mac``: the Layer-1 signature (present once a key is configured, NULL on legacy/pre-key
    rows) that :func:`row_status` reads to tell "sealed/signed" apart from "unprotected"."""
    return events._row_to_dict(row) | {"row_mac": row.row_mac}


def _halves(
    name: str, ref: Reference, type_: str | None, id_: Any | None
) -> tuple[str | None, str | None]:
    """Resolve one reference field to its ``(type, id)`` halves, accepting either the paired
    ``subject=``/``actor=`` form or the split ``*_type=``/``*_id=`` one — the same contract as
    :func:`firm.audit.events.history`, including that passing both is a ``ValueError``."""
    if ref is not None and (type_ is not None or id_ is not None):
        raise ValueError(f"pass either {name}= or {name}_type=/{name}_id=, not both")
    if ref is not None:
        type_, id_, _ = events._ref(ref)
    # Explicit split filters match history(), including an empty string.
    # Only an absent half removes a predicate.
    return (None if type_ is None else str(type_), None if id_ is None else str(id_))


def _naive_utc(value: datetime | None) -> datetime | None:
    """A time bound as the naive UTC the log stores; an aware value is converted first."""
    if value is None or value.tzinfo is None:
        return value
    return value.astimezone(UTC).replace(tzinfo=None)


def _apply_filters(
    stmt: Any,
    *,
    action: str | None,
    subject_type: str | None,
    subject_id: str | None,
    actor_type: str | None,
    actor_id: str | None,
    related_to: Reference = None,
    correlation_id: str | None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> Any:
    """Shared by :func:`audit_search` and :func:`audit_count`, so the count always matches exactly
    the rows a search would return for the same filters. Each half filters independently, so
    ``subject_type="Invoice"`` alone matches every invoice regardless of id. ``since``/``until``
    are a half-open range on the indexed ``created_at``."""
    since, until = _naive_utc(since), _naive_utc(until)
    if since is not None:
        stmt = stmt.where(_audits.c.created_at >= since)
    if until is not None:
        stmt = stmt.where(_audits.c.created_at < until)
    if related_to is not None:
        stmt = stmt.where(events.related_predicate(related_to))
    if action is not None:
        stmt = stmt.where(_audits.c.action == action)
    if subject_type is not None:
        stmt = stmt.where(_audits.c.subject_type == subject_type)
    if subject_id is not None:
        stmt = stmt.where(_audits.c.subject_id == subject_id)
    if actor_type is not None:
        stmt = stmt.where(_audits.c.actor_type == actor_type)
    if actor_id is not None:
        stmt = stmt.where(_audits.c.actor_id == actor_id)
    if correlation_id is not None:
        stmt = stmt.where(_audits.c.correlation_id == correlation_id)
    return stmt


def audit_count(
    conn: Connection,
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
    """The number of events matching these filters — for pagination, not the (unfiltered) log-wide
    total in :func:`audit_stats`. Filters are exactly :func:`audit_search`'s; see it for the two
    accepted reference forms and the time range."""
    subject_type, subject_id = _halves("subject", subject, subject_type, subject_id)
    actor_type, actor_id = _halves("actor", actor, actor_type, actor_id)
    stmt = _apply_filters(
        select(func.count()).select_from(_audits),
        action=action,
        subject_type=subject_type,
        subject_id=subject_id,
        actor_type=actor_type,
        actor_id=actor_id,
        related_to=related_to,
        correlation_id=correlation_id,
        since=since,
        until=until,
    )
    return conn.execute(_archive_filter(conn, stmt, archived)).scalar_one()


def _archive_stream(conn: Connection) -> str | None:
    """The stream this log archives under, or ``None`` when it has no archive policy."""
    policy = schema.archive_policy
    if not inspect(conn).has_table(policy.name):
        return None
    return conn.scalar(select(policy.c.stream).where(policy.c.id == "1")) or None


def _acknowledged() -> Any:
    """Archive members whose batch has a receipt: the candidates for "archived"."""
    member, batch = schema.archive_members, schema.archive_batches
    return (
        select(member.c.event_id, member.c.fingerprint)
        .join_from(member, batch, member.c.batch_id == batch.c.id)
        .where(batch.c.receipt.is_not(None))
        .subquery()
    )


def _archive_candidates(stmt: Any, acknowledged: Any) -> Any:
    imports = schema.archive_imports
    return (
        stmt.with_only_columns(_audits, acknowledged.c.fingerprint, imports.c.provenance)
        .order_by(None)
        .join_from(_audits, acknowledged, acknowledged.c.event_id == _audits.c.id)
        .outerjoin(imports, imports.c.event_id == _audits.c.id)
    )


def _archive_filter(conn: Connection, stmt: Any, archived: bool | None) -> Any:
    """Leave counting and pagination in SQL. Only changed or unindexed candidates
    need Python's canonical fingerprint check (including imported provenance).
    """
    if archived is None:
        return stmt
    from .archive.store import fingerprint
    from .storage.sql.archive import entry_for
    from .storage.sql.archive_index import unchecked

    stream = _archive_stream(conn)
    if not stream:
        return stmt.where(False) if archived else stmt

    acknowledged = _acknowledged()
    candidates = _archive_candidates(stmt, acknowledged).execution_options(yield_per=256)
    changed = []
    with conn.execute(unchecked(conn, stream, candidates, acknowledged)) as rows:
        for row in rows:
            provenance = json.loads(row.provenance) if row.provenance is not None else None
            if fingerprint(entry_for(stream, row, provenance)) != row.fingerprint:
                changed.append(row.id)
    matches = _audits.c.id.in_(select(acknowledged.c.event_id))
    if changed:
        matches = matches & _audits.c.id.not_in(changed)
    return stmt.where(matches if archived else ~matches)


#: The most events :func:`audit_archive_counts` will re-check in Python before giving up.
ARCHIVE_COUNT_CHECKS = 500


def audit_archive_counts(
    conn: Connection, *, max_checks: int = ARCHIVE_COUNT_CHECKS
) -> dict[str, Any] | None:
    """How much of the log has a copy in the archive, or ``None`` when it is not archived.

    Returns ``events`` (all events), ``archived`` (events in an acknowledged batch whose content
    still matches the archived copy, exactly as ``audit_count(archived=True)`` counts them),
    ``unarchived`` (the rest) and ``pending_batches`` (reserved batches without a receipt yet).

    Cost: counts of events and batches, then one pass over the acknowledged members joined to
    their events to find those without a current index entry (on PostgreSQL/MySQL that pass
    hashes each member row in SQL; SQLite's triggers keep the index current instead), stopping
    once more than ``max_checks`` are found; those few get the canonical fingerprint check in
    Python. Past ``max_checks`` ``archived``/``unarchived`` are ``None`` rather than a slow page.
    The S3 counterpart always returns ``None``."""
    from .archive.store import fingerprint
    from .storage.sql.archive import entry_for
    from .storage.sql.archive_index import unchecked

    stream = _archive_stream(conn)
    if not stream:
        return None
    batches = schema.archive_batches
    events = conn.execute(select(func.count()).select_from(_audits)).scalar_one()
    pending = conn.execute(
        select(func.count()).select_from(batches).where(batches.c.receipt.is_(None))
    ).scalar_one()
    acknowledged = _acknowledged()
    candidates = _archive_candidates(select(_audits), acknowledged)
    to_check = conn.execute(
        unchecked(conn, stream, candidates, acknowledged).limit(max(max_checks, -1) + 1)
    ).all()
    archived = None
    if len(to_check) <= max_checks:
        changed = 0
        for row in to_check:
            provenance = json.loads(row.provenance) if row.provenance is not None else None
            if fingerprint(entry_for(stream, row, provenance)) != row.fingerprint:
                changed += 1
        members = conn.execute(
            select(func.count())
            .select_from(_audits)
            .where(_audits.c.id.in_(select(acknowledged.c.event_id)))
        ).scalar_one()
        archived = members - changed
    return {
        "events": events,
        "archived": archived,
        "unarchived": None if archived is None else events - archived,
        "pending_batches": pending,
    }


def audit_search(
    conn: Connection,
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
    """One page of matching events, as dicts (the ``history()`` shape plus ``row_mac``).

    ``subject``/``actor`` filter on the ``(type, id)`` of any accepted reference (a domain object,
    an explicit tuple, a :class:`firm.audit.Ref`, or a bare ``"label"`` string → **type only**, so
    ``subject="Invoice:42"`` filters on the *type* ``"Invoice:42"``, not on type + id — split it
    yourself, or pass ``("Invoice", 42)``, to filter the pair); ``subject_type``/``subject_id``/
    ``actor_type``/``actor_id`` filter on either half independently. Passing both forms for the
    same field is a ``ValueError``.

    ``since``/``until`` keep events with ``since <= created_at < until`` (either may be omitted);
    a timezone-aware bound is converted to the naive UTC the log stores.

    ``sort`` is one of :data:`SORT_COLUMNS` and ``dir`` is ``"asc"``/``"desc"``; anything else
    falls back to :data:`DEFAULT_SORT` / descending rather than raising, so a stray query
    parameter degrades instead of erroring. Rows always carry an id tiebreaker, so paging is
    stable when the sort key ties.
    """
    _check_window(limit, offset)
    subject_type, subject_id = _halves("subject", subject, subject_type, subject_id)
    actor_type, actor_id = _halves("actor", actor, actor_type, actor_id)
    stmt = _apply_filters(
        select(_audits),
        action=action,
        subject_type=subject_type,
        subject_id=subject_id,
        actor_type=actor_type,
        actor_id=actor_id,
        related_to=related_to,
        correlation_id=correlation_id,
        since=since,
        until=until,
    )

    columns = SORT_COLUMNS.get(sort, SORT_COLUMNS[DEFAULT_SORT])
    # PostgreSQL defaults to NULLS LAST in ascending order. Normalize missing
    # references across providers without changing indexed id or timestamp sorts.
    keys = [key for c in columns for key in ((c.is_not(None), c) if c.nullable else (c,))]
    order = [c.asc() for c in keys] if dir == "asc" else [c.desc() for c in keys]
    if sort != "id":
        order.append(_audits.c.id.desc())  # stable order across pages when the sort key ties
    stmt = stmt.order_by(*order)
    stmt = _archive_filter(conn, stmt, archived).limit(limit).offset(offset)

    return _events(conn, conn.execute(stmt).all(), include_archive)


def _events(conn: Connection, rows: Sequence[Any], include_archive: bool) -> list[dict[str, Any]]:
    result = [_event_dict(row) for row in rows]
    if not include_archive or not rows:
        return result
    confirmed: set[int] = set()
    if inspect(conn).has_table(schema.archive_policy.name):
        from .storage.sql.archive import verified_ids

        stream = conn.scalar(
            select(schema.archive_policy.c.stream).where(schema.archive_policy.c.id == "1")
        )
        if stream:
            confirmed = verified_ids(conn, stream, rows)
    for event in result:
        event["archived"] = event["id"] in confirmed
    return result


def audit_detail(
    conn: Connection, event_id: int, *, include_archive: bool = False
) -> dict[str, Any] | None:
    """One event by id — like :func:`firm.audit.events.get`, plus the ``row_mac`` that
    :func:`row_status` needs to classify it — or ``None`` when no such event exists."""
    row = conn.execute(select(_audits).where(_audits.c.id == event_id)).first()
    return None if row is None else _events(conn, [row], include_archive)[0]


# -- per-row tamper-evidence status ------------------------------------------------------------
# The integrity *state* (below) reports the deployment-wide verdict; this pair reports the status
# of one audit row, so a row reads as sealed / signed-not-sealed / unprotected / tampered at a
# glance. :func:`row_integrity_context` gathers the two cheap signals once per page;
# :func:`row_status` is pure over a single row + that context, so the priority table is
# unit-testable without a database.


#: Hard cap on the ``affected_identifiers`` JSON these helpers will parse. The verifier bounds it
#: to :data:`firm.audit.verify._MAX_AFFECTED` small findings, so anything larger is corrupt or
#: hostile. Rejecting it before ``json.loads`` (and catching ``RecursionError`` below) keeps a
#: DB-write attacker from crashing every reader with an oversized or deeply-nested blob (Bug #3):
#: a dashboard re-parses this on every request, so an uncaught parse crash is a persistent DoS.
_MAX_AFFECTED_JSON = 64 * 1024


def _parse_affected(raw: str | None) -> tuple[set[int], bool]:
    """One defensive parse of the ``affected_identifiers`` JSON, yielding both signals
    :func:`row_integrity_context` needs: the integer row ids the latest verify run flagged as
    tampered (booleans excluded even though ``bool`` is an ``int`` subclass), and whether the
    verifier truncated the list (the ``kind="more"`` overflow marker) — when it did, the id set is
    *incomplete*, so a sealed row not in it may still be one of the un-listed tampered rows and a
    reader must not vouch for it as verified (Bug #8). Malformed/absent/oversized/deeply-nested
    data yields ``(set(), False)``, never an exception."""
    if not raw or len(raw) > _MAX_AFFECTED_JSON:
        return set(), False
    try:
        items = json.loads(raw)
    except (ValueError, TypeError, RecursionError):
        return set(), False
    if not isinstance(items, list):
        return set(), False
    ids: set[int] = set()
    truncated = False
    for item in items:
        if not isinstance(item, dict):
            continue
        if item.get("kind") == "more":
            truncated = True
        if item.get("verdict") != "tampered":
            continue
        id_ = item.get("id")
        if isinstance(id_, int) and not isinstance(id_, bool):
            ids.add(id_)
    return ids, truncated


def row_integrity_context(conn: Connection) -> dict[str, Any]:
    """The signals :func:`row_status` needs, gathered once per page: whether tamper-evidence is in
    use at all (``active`` — any seal/activation/floor record exists or a verify run has happened),
    the newest covering seal's ``to_id`` (``max_sealed_to_id``, 0 when nothing is sealed), and the
    set of row ids the latest verify flagged tampered (``tampered_ids``). When ``active`` is False
    every row's status is ``None``, so a plain audit log carries no integrity dimension at all."""
    any_record = conn.execute(select(_seals.c.id).limit(1)).first() is not None
    max_to = conn.execute(select(func.max(_seals.c.to_id)).where(_seals.c.kind == "seal")).scalar()
    status = verify_status_row(conn)
    affected = status["affected_identifiers"] if status else None
    tampered_ids, truncated = _parse_affected(affected)
    return {
        "active": any_record or status is not None,
        "max_sealed_to_id": max_to or 0,
        "tampered_ids": tampered_ids,
        # The truncation marker only matters on a tampered run: that is when the incomplete id set
        # would otherwise let a sealed row falsely read as verified (Bug #8).
        "tampered_truncated": bool(status and status["outcome"] == "tampered" and truncated),
    }


def row_status(row: dict[str, Any], ctx: dict[str, Any]) -> str | None:
    """One row's tamper-evidence status, or ``None`` when tamper-evidence is not in use (so the
    caller reports nothing). Priority, top wins: ``tampered`` (verify flagged this row id) >
    ``unprotected`` (no signature — a legacy pre-key row) > ``unsealed`` (signed but past the newest
    seal — the grace-window tail) > ``sealed`` (signed and within a seal).

    When the latest run flagged more tampered rows than its ``affected_identifiers`` lists ids for
    (``ctx["tampered_truncated"]`` — Bug #8), a sealed row not in the known set may still be one of
    the un-listed tampered rows, so it degrades to ``unverified`` (honest: "sealed, but this run
    could not vouch for it") instead of falsely reading ``sealed``."""
    if not ctx["active"]:
        return None
    if row["id"] in ctx["tampered_ids"]:
        return "tampered"
    if row["row_mac"] is None:
        return "unprotected"
    if row["id"] > ctx["max_sealed_to_id"]:
        return "unsealed"
    if ctx.get("tampered_truncated"):
        return "unverified"  # a truncated tamper run cannot vouch for this sealed row
    return "sealed"


# -- deployment-wide integrity state -----------------------------------------------------------
# The verifier (opt-in) upserts one ``firm_audit_verify_status`` row after each run; this tail
# reads it and folds it — together with whether integrity is switched on at all — into a single
# derived state with a severity. Nothing here presents anything: it only decides *which* of the six
# states applies, so the whole state table is unit-testable without a database.

# Liveness thresholds (seconds). Independent of the stored verdict, the derived state escalates to
# ``warn`` when the last verify run — or the newest anchor — is older than these, so a verify cron
# or anchor sink that quietly died surfaces within one threshold rather than ageing behind a stale
# ``ok``. Both are overridable by the caller.
DEFAULT_VERIFY_MAX_AGE = 24 * 60 * 60.0  # a nightly verify that skips a whole day goes to warn
DEFAULT_ANCHOR_MAX_AGE = 3 * 60.0  # 3x the 60s seal interval, matching the CLI's ``anchor_max_age``


@dataclass(frozen=True)
class IntegrityConfig:
    """Whether tamper-evidence is switched on for this deployment — the signal that tells
    "configured but never verified" apart from "no key at all". ``key_configured`` is supplied by
    the caller (the reading process's ``FIRM_AUDIT_KEY``), never inferred from whether a status row
    happens to exist; ``sealing_active`` / ``sealing_since`` come from the explicit signed
    activation marker written by the first sealer pass."""

    key_configured: bool
    sealing_active: bool
    sealing_since: datetime | None


@dataclass(frozen=True)
class IntegrityState:
    """The derived integrity state. ``tone`` is its severity (``ok``/``warn``/``danger``/
    ``neutral``, like log levels); ``escalate`` is whether this state deserves prominent surfacing
    beyond a dedicated integrity view (tampering and stalled-pipeline liveness do, a healthy state
    does not); ``causes`` are machine tokens (``stale``, ``sealer_stalled``, ``anchor_stale``,
    ``verify_warnings``) a caller can turn into itemized prose. ``status``/``config`` carry the raw
    values behind the verdict (timestamps, counts, the affected range);
    ``verify_max_age``/``anchor_max_age`` are the thresholds this state was derived under, so a
    caller can name them honestly."""

    state: str
    tone: str
    escalate: bool
    causes: tuple[str, ...]
    status: dict[str, Any] | None
    config: IntegrityConfig
    verify_max_age: float
    anchor_max_age: float


def verify_status_row(conn: Connection) -> dict[str, Any] | None:
    """The single ``firm_audit_verify_status`` row the verifier upserts, as a plain dict, or
    ``None`` when verify has never run. Read by its fixed primary key
    (:data:`firm.audit.verify._STATUS_ID`) — the one canonical row the verifier upserts — **not**
    the newest by ``ran_at``. Ordering by ``ran_at`` would let a DB-write attacker insert a second,
    far-future ``outcome="ok"`` row and keep readers reporting a healthy log even after real
    verifies flagged tampering (Bug #2); the id-keyed read always reflects the last genuine verify
    run."""
    row = conn.execute(select(_verify_status).where(_verify_status.c.id == _STATUS_ID)).first()
    if row is None:
        return None
    return {
        "ran_at": row.ran_at,
        "outcome": row.outcome,
        "ok_count": row.ok_count,
        "warning_count": row.warning_count,
        "unprotected_count": row.unprotected_count,
        "tampered_count": row.tampered_count,
        "error_message": row.error_message,
        "last_full_coverage_at": row.last_full_coverage_at,
        "newest_anchor_at": row.newest_anchor_at,
        "anchor_configured": row.anchor_configured,
        "unsealed_tail_count": row.unsealed_tail_count,
        "unsealed_tail_oldest_at": row.unsealed_tail_oldest_at,
        # JSON list of ``{"kind", "label", "id"?, "message"?, "verdict"}`` on tampering.
        "affected_identifiers": row.affected_identifiers,
        "duration_seconds": row.duration_seconds,
    }


def integrity_config(conn: Connection, *, key_configured: bool) -> IntegrityConfig:
    """Whether integrity is switched on. ``key_configured`` is the calling process's own
    ``FIRM_AUDIT_KEY`` presence (passed in, not read here); sealing state comes only from the
    explicit signed ``kind="activation"`` marker, whose ``sealed_at`` is the activation moment."""
    since = conn.execute(
        select(func.min(_seals.c.sealed_at)).where(_seals.c.kind == "activation")
    ).scalar_one()
    return IntegrityConfig(
        key_configured=key_configured, sealing_active=since is not None, sealing_since=since
    )


def _age(now: datetime, value: datetime | None) -> float | None:
    """Seconds between ``now`` and ``value`` (both timezone-naive UTC per :func:`now_utc`), or
    ``None`` when ``value`` is absent."""
    return None if value is None else (now - value).total_seconds()


def integrity_state(
    status: dict[str, Any] | None,
    config: IntegrityConfig,
    *,
    now: datetime | None = None,
    verify_max_age: float = DEFAULT_VERIFY_MAX_AGE,
    anchor_max_age: float = DEFAULT_ANCHOR_MAX_AGE,
) -> IntegrityState:
    """Fold the status row + config into one derived state (pure — no I/O, so the whole state
    table is unit-tested directly). Priority: proven tampering dominates everything; then the
    "configured but never ran" vs "not configured" split on ``config`` (never on whether a status
    row exists); then verdict plus the liveness/anchor staleness that forces ``warn`` regardless of
    the stored verdict (a dead verify cron cannot record its own death)."""
    now = now or now_utc()
    configured = config.key_configured or config.sealing_active

    def make(state: str, tone: str, escalate: bool, causes: tuple[str, ...] = ()) -> IntegrityState:
        return IntegrityState(
            state, tone, escalate, causes, status, config, verify_max_age, anchor_max_age
        )

    if status is None:
        return (
            make("never_ran", "warn", True)
            if configured
            else make("not_configured", "neutral", False)
        )

    if status["outcome"] == "tampered" or status["tampered_count"]:
        return make("tampered", "danger", True)

    # Liveness / staleness — these force ``warn`` even over a stored ``ok``.
    causes: list[str] = []
    ran_age = _age(now, status["ran_at"])
    if ran_age is not None and ran_age > verify_max_age:
        causes.append("stale")
    tail_age = _age(now, status["unsealed_tail_oldest_at"])
    if tail_age is not None and tail_age > verify_max_age:
        causes.append("sealer_stalled")
    anchor_age = _age(now, status["newest_anchor_at"])
    # anchor-absent-by-design (``anchor_configured`` False) never reads as "stale".
    if status["anchor_configured"] and anchor_age is not None and anchor_age > anchor_max_age:
        causes.append("anchor_stale")
    if status["warning_count"]:
        causes.append("verify_warnings")

    if status["outcome"] == "error":
        # ERROR (verify itself failed, e.g. unknown key_id) is a warning that counts toward
        # liveness, so it escalates; ``danger`` stays reserved for proven tampering.
        return make("error", "warn", True, tuple(causes))
    if status["outcome"] == "warning" or causes:
        # Only a stalled pipeline (verify not running, sealer behind) escalates; a verifier or
        # stale-anchor warning stays in the integrity view.
        liveness = bool({"stale", "sealer_stalled"}.intersection(causes))
        return make("warning", "warn", liveness, tuple(causes))
    return make("ok", "ok", False)
