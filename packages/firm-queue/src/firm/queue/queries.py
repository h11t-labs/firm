"""Read-only queries over the firm-queue schema (SQLAlchemy only — no heavy deps).

These functions are a supported read surface — the dashboard (firm-ui) builds on it, and so can
your own dashboards, exporters, or health checks. Changing their signatures is a breaking change.

Everything here is a plain ``SELECT`` taking a live ``Connection`` and returning dicts, so it's
trivially testable without a running server and keeps callers free of ORM objects.

Input contract: a negative ``limit``/``offset`` and an unknown ``state`` raise ``ValueError``
rather than reaching the database.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import func, select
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
    _check_window(limit, offset)
    if state not in STATES:
        raise ValueError(f"unknown state {state!r}; expected one of {', '.join(STATES)}")
    cols = [_jobs.c.id, _jobs.c.queue_name, _jobs.c.class_name, _jobs.c.priority, _jobs.c.attempts]
    if state == "finished":
        stmt = (
            select(*cols, _jobs.c.finished_at.label("ts"))
            .where(_jobs.c.finished_at.is_not(None))
            .order_by(_jobs.c.finished_at.desc())
        )
    else:
        table = _EXEC_TABLES[state]
        ts = _STATE_TS[state]
        order = ts.asc() if state == "scheduled" else _jobs.c.id.desc()
        if state == "failed":
            cols = [*cols, _failed.c.error.label("error")]
        stmt = (
            select(*cols, ts.label("ts"))
            .select_from(table.join(_jobs, table.c.job_id == _jobs.c.id))
            .order_by(order)
        )
    if queue is not None:
        stmt = stmt.where(_jobs.c.queue_name == queue)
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
