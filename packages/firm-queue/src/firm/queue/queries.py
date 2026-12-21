"""Read-only queries over the firm-queue schema (SQLAlchemy only — no heavy deps).

These functions are a supported read surface — the dashboard (firm-ui) builds on it, and so can
your own dashboards, exporters, or health checks. Changing their signatures is a breaking change.

Everything here is a plain ``SELECT`` taking a live ``Connection`` and returning dicts, so it's
trivially testable without a running server and keeps callers free of ORM objects.

Input contract: a negative ``limit``/``offset`` and an unknown ``state`` raise ``ValueError``
rather than reaching the database.
"""

from __future__ import annotations

import itertools
import re
from collections.abc import Collection
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import ColumnElement, Select, case, func, or_, select, true
from sqlalchemy.engine import Connection

from . import schema

_jobs = schema.jobs
_ready = schema.ready_executions
_claimed = schema.claimed_executions
_scheduled = schema.scheduled_executions
_blocked = schema.blocked_executions
_failed = schema.failed_executions
_processes = schema.processes
_recurring = schema.recurring_tasks
_pauses = schema.pauses

_EXEC_TABLES = {
    "ready": _ready,
    "scheduled": _scheduled,
    "blocked": _blocked,
    "claimed": _claimed,
    "failed": _failed,
}

# The states, in display order. "finished" is derived from jobs.finished_at, not an exec table.
STATES = ("ready", "scheduled", "blocked", "claimed", "failed", "finished")

_STATE_TS = {
    "ready": _ready.c.created_at,
    "claimed": _claimed.c.created_at,
    "blocked": _blocked.c.created_at,
    "failed": _failed.c.created_at,
    "scheduled": _scheduled.c.scheduled_at,
}

DEFAULT_ALIVE_THRESHOLD = 300.0


def _check_window(limit: int, offset: int) -> None:
    """Reject a negative page window before it reaches SQL — the backends disagree about what a
    negative LIMIT/OFFSET means (SQLite reads a negative limit as "no limit"), so it is a caller
    bug worth naming rather than a silently different result set."""
    if limit < 0:
        raise ValueError(f"limit must be >= 0, got {limit}")
    if offset < 0:
        raise ValueError(f"offset must be >= 0, got {offset}")


def state_counts(conn: Connection, queue: str | None = None) -> dict[str, int]:
    """Per-state job counts, optionally scoped to one queue. Only claimed/failed executions lack
    their own ``queue_name`` column, so a queue filter joins back to ``jobs`` for every state —
    the unfiltered (common) path stays a plain per-table count with no join."""
    counts: dict[str, int] = {}
    for state, table in _EXEC_TABLES.items():
        if queue is None:
            stmt = select(func.count()).select_from(table)
        else:
            stmt = (
                select(func.count())
                .select_from(table.join(_jobs, table.c.job_id == _jobs.c.id))
                .where(_jobs.c.queue_name == queue)
            )
        counts[state] = conn.execute(stmt).scalar() or 0

    finished_stmt = select(func.count()).select_from(_jobs).where(_jobs.c.finished_at.is_not(None))
    total_stmt = select(func.count()).select_from(_jobs)
    if queue is not None:
        finished_stmt = finished_stmt.where(_jobs.c.queue_name == queue)
        total_stmt = total_stmt.where(_jobs.c.queue_name == queue)
    counts["finished"] = conn.execute(finished_stmt).scalar() or 0
    counts["total"] = conn.execute(total_stmt).scalar() or 0
    return counts


def _latency(now: datetime, oldest: datetime | None) -> float:
    """Seconds ``oldest`` has been waiting as of ``now`` — the one definition of queue latency
    (0.0 when the queue is empty, clamped at 0.0 against clock skew)."""
    return 0.0 if oldest is None else max(0.0, (now - oldest).total_seconds())


def queue_names(conn: Connection) -> list[str]:
    """Distinct queue names that currently have ready jobs, sorted."""
    rows = conn.execute(select(_ready.c.queue_name).distinct().order_by(_ready.c.queue_name))
    return [row[0] for row in rows]


def queue_size(conn: Connection, queue: str) -> int:
    """Number of ready jobs in ``queue``."""
    return (
        conn.execute(
            select(func.count()).select_from(_ready).where(_ready.c.queue_name == queue)
        ).scalar()
        or 0
    )


def queue_latency(conn: Connection, queue: str, now: datetime) -> float:
    """Seconds since the oldest ready job in ``queue`` was enqueued (0.0 if empty), as of
    ``now``."""
    oldest = conn.execute(
        select(func.min(_ready.c.created_at)).where(_ready.c.queue_name == queue)
    ).scalar()
    return _latency(now, oldest)


def queue_rows(conn: Connection, now: datetime) -> list[dict[str, Any]]:
    """One row per queue that has ready work or is paused: ``name``, ``size``, ``latency``
    (seconds since the oldest ready job, measured against ``now``) and ``paused``. Two queries
    total — one grouped over the ready executions, one over the pauses — however many queues
    there are."""
    stats = {
        r.queue_name: r
        for r in conn.execute(
            select(
                _ready.c.queue_name,
                func.count().label("size"),
                func.min(_ready.c.created_at).label("oldest"),
            ).group_by(_ready.c.queue_name)
        )
    }
    paused_names = {r[0] for r in conn.execute(select(_pauses.c.queue_name))}
    return [
        {
            "name": name,
            "size": stats[name].size if name in stats else 0,
            "latency": _latency(now, stats[name].oldest if name in stats else None),
            "paused": name in paused_names,
        }
        for name in sorted(stats.keys() | paused_names)
    ]


def jobs_by_state(
    conn: Connection, state: str, limit: int = 50, offset: int = 0, queue: str | None = None
) -> list[dict[str, Any]]:
    """A page of jobs in one of :data:`STATES`, newest first (``scheduled`` runs due-first). Each
    dict carries the job columns plus ``ts``, that state's own timestamp; ``failed`` jobs also carry
    ``error``, the recorded traceback text. An unknown ``state`` is a ``ValueError``."""
    return filtered_jobs(conn, state, queue=queue, limit=limit, offset=offset)


def _check_state(state: str) -> None:
    if state not in STATES:
        raise ValueError(f"unknown state {state!r}; expected one of {', '.join(STATES)}")


def _state_select(state: str, *cols: Any) -> Select[Any]:
    """``SELECT cols`` over the jobs in ``state``: the jobs table alone for ``finished``, the
    state's execution table joined to its jobs otherwise."""
    if state == "finished":
        return select(*cols).select_from(_jobs).where(_jobs.c.finished_at.is_not(None))
    table = _EXEC_TABLES[state]
    return select(*cols).select_from(table.join(_jobs, table.c.job_id == _jobs.c.id))


def exception_matches(name: str) -> ColumnElement[bool]:
    """Whether a failed job's recorded traceback names the exception class ``name`` (the bare
    class name, as :func:`failed_exceptions` reports it) at the start of a line or after a dot.

    A substring test, so it runs on every backend and keeps a filtered list, its count and its
    pages consistent. It is an approximation: a chained traceback ("During handling of the above
    exception...") also matches the class of an earlier exception in the chain, and a dotted
    ``pkg.Name:`` inside a message matches too; case-sensitivity follows the backend's LIKE."""
    col = _failed.c.error
    clauses: list[ColumnElement[bool]] = []
    for end in (":", "\n"):
        clauses.append(col.startswith(f"{name}{end}", autoescape=True))
        for lead in ("\n", "."):
            clauses.append(col.contains(f"{lead}{name}{end}", autoescape=True))
    clauses.append(col == name)
    return or_(*clauses)


def _filtered(
    stmt: Select[Any],
    state: str,
    *,
    queue: str | None,
    class_name: str | None,
    exception: str | None,
    search: str | None,
) -> Select[Any]:
    if exception is not None and state != "failed":
        raise ValueError("the exception filter applies to failed jobs only")
    if queue is not None:
        stmt = stmt.where(_jobs.c.queue_name == queue)
    if class_name is not None:
        stmt = stmt.where(_jobs.c.class_name == class_name)
    if exception is not None:
        stmt = stmt.where(exception_matches(exception))
    if search:
        # Lower-cased on both sides so every backend agrees on case-insensitivity.
        stmt = stmt.where(func.lower(_jobs.c.class_name).contains(search.lower(), autoescape=True))
    return stmt


def filtered_jobs(
    conn: Connection,
    state: str,
    *,
    queue: str | None = None,
    class_name: str | None = None,
    exception: str | None = None,
    search: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[dict[str, Any]]:
    """Like :func:`jobs_by_state`, narrowed by any of: ``queue`` (exact name), ``class_name``
    (exact job class), ``exception`` (failed jobs only: the exception class named in the
    traceback, see :func:`exception_matches`) and ``search`` (a case-insensitive substring of the
    job class). Rows come in the same order and shape as :func:`jobs_by_state`."""
    _check_window(limit, offset)
    _check_state(state)
    cols = [_jobs.c.id, _jobs.c.queue_name, _jobs.c.class_name, _jobs.c.priority, _jobs.c.attempts]
    if state == "finished":
        stmt = _state_select(state, *cols, _jobs.c.finished_at.label("ts")).order_by(
            _jobs.c.finished_at.desc()
        )
    else:
        ts = _STATE_TS[state]
        if state == "failed":
            cols = [*cols, _failed.c.error.label("error")]
        order = ts.asc() if state == "scheduled" else _jobs.c.id.desc()
        stmt = _state_select(state, *cols, ts.label("ts")).order_by(order)
    stmt = _filtered(
        stmt, state, queue=queue, class_name=class_name, exception=exception, search=search
    )
    rows = conn.execute(stmt.limit(limit).offset(offset)).all()
    jobs = [
        {
            "id": r.id,
            "queue_name": r.queue_name,
            "class_name": r.class_name,
            "priority": r.priority,
            "attempts": r.attempts,
            "ts": r.ts,
        }
        for r in rows
    ]
    if state == "failed":
        for job, r in zip(jobs, rows, strict=True):
            job["error"] = r.error
    return jobs


def count_jobs(
    conn: Connection,
    state: str,
    *,
    queue: str | None = None,
    class_name: str | None = None,
    exception: str | None = None,
    search: str | None = None,
) -> int:
    """How many jobs :func:`filtered_jobs` would page through with the same filters."""
    _check_state(state)
    stmt = _filtered(
        _state_select(state, func.count()),
        state,
        queue=queue,
        class_name=class_name,
        exception=exception,
        search=search,
    )
    return conn.execute(stmt).scalar() or 0


def job_ids(
    conn: Connection,
    state: str,
    *,
    queue: str | None = None,
    class_name: str | None = None,
    exception: str | None = None,
    search: str | None = None,
    among: Collection[int] | None = None,
    after: int = 0,
    failed_upto: int | None = None,
    limit: int = 500,
) -> list[int]:
    """Ids of jobs in ``state`` matching the :func:`filtered_jobs` filters, ascending and above
    ``after``, at most ``limit`` of them; ``among`` further restricts them to the given ids, and
    ``failed_upto`` (failed jobs only) to failures recorded up to :func:`newest_failure`'s mark.

    Built for bulk actions: walk the matches by passing the last id back as ``after``, so jobs
    an action leaves in place (a discard refused for a running job) are never revisited."""
    _check_window(limit, 0)
    _check_state(state)
    stmt = _filtered(
        _state_select(state, _jobs.c.id),
        state,
        queue=queue,
        class_name=class_name,
        exception=exception,
        search=search,
    ).where(_jobs.c.id > after)
    if among is not None:
        stmt = stmt.where(_jobs.c.id.in_(list(among)))
    if failed_upto is not None:
        if state != "failed":
            raise ValueError("failed_upto applies to failed jobs only")
        stmt = stmt.where(_failed.c.id <= failed_upto)
    return [row[0] for row in conn.execute(stmt.order_by(_jobs.c.id).limit(limit))]


def newest_failure(conn: Connection) -> int:
    """A mark for the failures recorded so far (0 with none): pass it to :func:`job_ids` as
    ``failed_upto`` so a bulk action leaves alone what fails after the operator looked."""
    return conn.execute(select(func.max(_failed.c.id))).scalar() or 0


def job_groups(
    conn: Connection,
    state: str,
    by: str,
    *,
    queue: str | None = None,
    class_name: str | None = None,
    exception: str | None = None,
    search: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """The jobs in ``state`` counted per ``by`` (``"queue"`` or ``"class"``), largest group first,
    at most ``limit`` groups: ``[{"name": ..., "count": ...}]``. The :func:`filtered_jobs` filters
    narrow the jobs counted, so a filter menu can show what each choice would leave."""
    _check_window(limit, 0)
    _check_state(state)
    columns = {"queue": _jobs.c.queue_name, "class": _jobs.c.class_name}
    if by not in columns:
        raise ValueError(f"unknown grouping {by!r}; expected 'queue' or 'class'")
    col = columns[by]
    n = func.count().label("n")
    stmt = _filtered(
        _state_select(state, col.label("name"), n),
        state,
        queue=queue,
        class_name=class_name,
        exception=exception,
        search=search,
    )
    rows = conn.execute(stmt.group_by(col).order_by(n.desc(), col).limit(limit))
    return [{"name": r.name, "count": r.n} for r in rows]


# The line a Python traceback ends on: ``module.Error: message`` or a bare ``Error``.
_EXCEPTION_LINE = re.compile(r"(?P<name>(?:[A-Za-z_]\w*\.)*[A-Z]\w*)(?:: (?P<message>.*))?")


def exception_line(error: str | None) -> dict[str, str] | None:
    """The exception a recorded traceback ends with, as ``{"name", "message", "line"}``: the bare
    class name (``GatewayTimeout`` for ``app.errors.GatewayTimeout: ...``), the rest of that line
    and the whole line. ``None`` when no unindented line looks like one.

    Reads the first such line after the last ``Traceback`` header: a chained traceback ends with
    the exception that was raised last, and a multi-line message may hold lines that look like an
    exception themselves (PostgreSQL's ``DETAIL:  Key (id)=(1) already exists.``)."""
    lines = (error or "").splitlines()
    starts = [i for i, line in enumerate(lines) if line.startswith("Traceback (most recent")]
    for line in lines[starts[-1] + 1 if starts else 0 :]:
        match = _EXCEPTION_LINE.fullmatch(line.rstrip())
        if match is not None:
            return {
                "name": match["name"].rsplit(".", 1)[-1],
                "message": match["message"] or "",
                "line": line.rstrip(),
            }
    return None


def exception_name(error: str | None) -> str | None:
    """The bare class name of the exception a recorded traceback ends with (``GatewayTimeout``
    for ``app.errors.GatewayTimeout: ...``), or ``None``; see :func:`exception_line`."""
    found = exception_line(error)
    return found["name"] if found else None


def failed_exceptions(
    conn: Connection,
    *,
    queue: str | None = None,
    class_name: str | None = None,
    search: str | None = None,
    sample: int = 200,
    limit: int = 10,
) -> list[dict[str, Any]]:
    """The exception classes failed jobs ended with, most frequent first:
    ``[{"name": ..., "count": ...}]``.

    The names come from the ``sample`` newest failed jobs (tracebacks are read and parsed with
    :func:`exception_name`, so older, rarer errors may be missing); at most ``limit`` are kept.
    With no more than ``sample`` failed jobs each count is exact: what filtering by
    :func:`exception_matches` yields. With more it is ``None``, since counting would search every
    traceback in the table, on a page that refreshes. The other filters narrow both steps."""
    _check_window(sample, 0)
    _check_window(limit, 0)
    filters = {"queue": queue, "class_name": class_name, "exception": None, "search": search}
    recent = _filtered(_state_select("failed", _failed.c.error), "failed", **filters).order_by(
        _failed.c.job_id.desc()
    )
    seen: dict[str, int] = {}
    errors = [error for (error,) in conn.execute(recent.limit(sample + 1))]
    for error in errors[:sample]:
        if (name := exception_name(error)) is not None:
            seen[name] = seen.get(name, 0) + 1
    names = sorted(seen, key=lambda name: (-seen[name], name))[:limit]
    if not names:
        return []
    if len(errors) > sample:
        return [{"name": name, "count": None} for name in names]
    counts = [
        func.coalesce(func.sum(case((exception_matches(name), 1), else_=0)), 0) for name in names
    ]
    row = conn.execute(_filtered(_state_select("failed", *counts), "failed", **filters)).one()
    out = [{"name": name, "count": int(n)} for name, n in zip(names, row, strict=True)]
    return sorted(out, key=lambda item: (-item["count"], item["name"]))


def jobs_per_hour(conn: Connection, now: datetime, hours: int = 24) -> list[dict[str, int]]:
    """Jobs that finished and jobs that failed in each of the last ``hours`` hours ending at
    ``now``, oldest hour first: ``[{"finished": ..., "failed": ...}]``.

    Counts what the tables hold now: finished jobs since cleared by retention, and failed jobs
    since retried or discarded, are not counted. One query per table: a range over the
    ``finished_at`` index, and a scan of the (unindexed) failed executions' ``created_at``."""
    if hours < 1:
        raise ValueError(f"hours must be >= 1, got {hours}")
    edges = [now - timedelta(hours=hours - i) for i in range(hours + 1)]

    def buckets(col: Any) -> list[Any]:
        return [
            func.coalesce(
                func.sum(
                    case(
                        # The newest hour takes everything up to "now" and the odd row past it.
                        ((col >= lo) & ((col < hi) if i < hours - 1 else true()), 1),
                        else_=0,
                    )
                ),
                0,
            )
            for i, (lo, hi) in enumerate(itertools.pairwise(edges))
        ]

    finished_at = _jobs.c.finished_at
    finished = conn.execute(select(*buckets(finished_at)).where(finished_at >= edges[0])).one()
    failed_at = _failed.c.created_at
    failed = conn.execute(select(*buckets(failed_at)).where(failed_at >= edges[0])).one()
    return [{"finished": int(f), "failed": int(x)} for f, x in zip(finished, failed, strict=True)]


def job_detail(conn: Connection, job_id: int) -> dict[str, Any] | None:
    """One job with its derived ``state`` (plus ``error``/``process_id`` where the state has
    them), or ``None`` when no such job exists. A single query: the job outer-joined against
    every execution table (a job appears in at most one), with :data:`STATES` order deciding
    the state when an execution row exists."""
    stmt = select(
        _jobs,
        *(table.c.job_id.label(f"{state}_job_id") for state, table in _EXEC_TABLES.items()),
        _failed.c.error.label("failed_error"),
        _claimed.c.process_id.label("claimed_process_id"),
    ).where(_jobs.c.id == job_id)
    for table in _EXEC_TABLES.values():
        stmt = stmt.outerjoin(table, table.c.job_id == _jobs.c.id)
    job = conn.execute(stmt).first()
    if job is None:
        return None
    state = "finished" if job.finished_at is not None else "unknown"
    error: str | None = None
    process_id: int | None = None
    for name in _EXEC_TABLES:
        if getattr(job, f"{name}_job_id") is not None:
            state = name
            if name == "failed":
                error = job.failed_error
            if name == "claimed":
                process_id = job.claimed_process_id
            break
    return {
        "id": job.id,
        "queue_name": job.queue_name,
        "class_name": job.class_name,
        "arguments": job.arguments,
        "priority": job.priority,
        "attempts": job.attempts,
        "scheduled_at": job.scheduled_at,
        "finished_at": job.finished_at,
        "concurrency_key": job.concurrency_key,
        "created_at": job.created_at,
        "state": state,
        "error": error,
        "process_id": process_id,
    }


def processes(
    conn: Connection, now: datetime, alive_threshold: float = DEFAULT_ALIVE_THRESHOLD
) -> list[dict[str, Any]]:
    """The registered worker/dispatcher processes, freshest heartbeat first. ``age`` is measured
    against ``now``; ``alive`` is that age within ``alive_threshold`` seconds."""
    rows = conn.execute(select(_processes).order_by(_processes.c.last_heartbeat_at.desc())).all()
    out: list[dict[str, Any]] = []
    for r in rows:
        age = (now - r.last_heartbeat_at).total_seconds()
        out.append(
            {
                "id": r.id,
                "kind": r.kind,
                "name": r.name,
                "pid": r.pid,
                "hostname": r.hostname,
                "last_heartbeat_at": r.last_heartbeat_at,
                "age": age,
                "alive": age <= alive_threshold,
            }
        )
    return out


def recurring(conn: Connection) -> list[dict[str, Any]]:
    """The registered recurring schedules, by key."""
    rows = conn.execute(select(_recurring).order_by(_recurring.c.key)).all()
    return [
        {
            "key": r.key,
            "schedule": r.schedule,
            "class_name": r.class_name,
            "queue_name": r.queue_name,
            "command": r.command,
        }
        for r in rows
    ]
