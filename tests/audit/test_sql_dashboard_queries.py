"""SQL-specific dashboard queries using the database fixture."""

from __future__ import annotations

from datetime import datetime

import pytest
from sqlalchemy import event

from firm.audit import AuditLog, queries


def test_audit_daily_buckets_by_utc_day_oldest_first(audit: AuditLog) -> None:
    from datetime import timedelta

    from firm._core.clock import now_utc
    from firm.audit import schema

    now = now_utc().replace(hour=12)
    with audit.engine.begin() as conn:
        for age in (0, 0, 2, 9):  # days ago; the last falls outside a 7-day window
            conn.execute(
                schema.audit_events.insert().values(
                    action="a", created_at=now - timedelta(days=age)
                )
            )
    with audit.engine.connect() as conn:
        days = queries.audit_daily(conn, now)
        assert queries.audit_daily(conn, now, days=1) == [{"day": now.date(), "count": 2}]
        with pytest.raises(ValueError, match="days must be >= 1"):
            queries.audit_daily(conn, now, days=0)
    assert days is not None
    assert [d["count"] for d in days] == [0, 0, 0, 0, 1, 0, 2]
    assert days[-1]["day"] == now.date() and days[0]["day"] == (now - timedelta(days=6)).date()


def test_audit_daily_binds_naive_utc_whatever_the_session_timezone(audit: AuditLog) -> None:
    from firm._core.clock import now_utc

    bound: list = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        for params in getattr(context, "compiled_parameters", None) or []:  # none on raw SQL
            bound.extend(v for v in params.values() if isinstance(v, datetime))

    event.listen(audit.engine, "before_cursor_execute", capture)
    try:
        with audit.engine.connect() as conn:
            queries.audit_daily(conn, now_utc())
    finally:
        event.remove(audit.engine, "before_cursor_execute", capture)
    assert bound and all(value.tzinfo is None for value in bound)


def test_audit_actions_ranks_by_count_then_name(audit: AuditLog) -> None:
    for action in ("b", "a", "c", "c", "b", "c"):
        audit.record(action)
    audit.record("a")
    with audit.engine.connect() as conn:
        ranked = queries.audit_actions(conn)
        assert [r["action"] for r in queries.audit_actions(conn, limit=1)] == ["c"]
        assert queries.audit_actions(conn, limit=0) == []
    assert [(r["action"], r["count"]) for r in ranked] == [("c", 3), ("a", 2), ("b", 2)]
    assert all(r["last_event_at"] is not None for r in ranked)


def test_audit_seal_counts_split_events_by_protection(audit: AuditLog) -> None:
    for _ in range(5):
        audit.record("a")
    ctx = {"active": True, "max_sealed_to_id": 2, "tampered_ids": set()}
    with audit.engine.connect() as conn:
        plain = queries.audit_seal_counts(conn, ctx)
        assert queries.audit_seal_counts(conn, ctx | {"active": False}) is None
    # no key configured in this fixture: every row is unsigned, whatever the seal covers
    assert plain == {"sealed": 0, "unsealed": 0, "unprotected": 5}


def test_time_range_filters_count_and_search_alike(audit: AuditLog) -> None:
    from datetime import UTC, timedelta

    from firm._core.clock import now_utc
    from firm.audit import schema

    now = now_utc().replace(microsecond=0)
    with audit.engine.begin() as conn:
        for hours in (0, 1, 5, 30):  # hours ago
            conn.execute(
                schema.audit_events.insert().values(
                    action=f"h{hours}", created_at=now - timedelta(hours=hours)
                )
            )
    with audit.engine.connect() as conn:
        day_ago = now - timedelta(days=1)
        recent = queries.audit_search(conn, since=day_ago)
        assert [r["action"] for r in recent] == ["h0", "h1", "h5"]
        assert queries.audit_count(conn, since=day_ago) == 3
        # until is exclusive, since inclusive
        window = {"since": now - timedelta(hours=5), "until": now - timedelta(hours=1)}
        assert [r["action"] for r in queries.audit_search(conn, **window)] == ["h5"]
        assert queries.audit_count(conn, **window) == 1
        # an aware bound means the same instant as the naive UTC the log stores
        aware = (now - timedelta(hours=2)).replace(tzinfo=UTC).astimezone(UTC)
        assert queries.audit_count(conn, since=aware) == 2
        assert queries.audit_count(conn, since=day_ago, action="h1") == 1


def test_archive_counts_none_without_an_archive(audit: AuditLog) -> None:
    audit.record("a")
    with audit.engine.connect() as conn:
        assert queries.audit_archive_counts(conn) is None


def test_archive_counts_split_archived_and_bound_the_check(audit: AuditLog, archive) -> None:
    from uuid import UUID

    from firm.audit.sql_archive import SQLArchiver

    for _ in range(3):
        audit.record("a")
    worker = SQLArchiver(audit, archive, stream=str(UUID(int=1)))
    worker.enable()
    with audit.engine.connect() as conn:
        assert queries.audit_archive_counts(conn) == {
            "events": 3,
            "archived": 0,
            "unarchived": 3,
            "pending_batches": 0,
        }
    worker.run_once()
    audit.record("b")
    with audit.engine.connect() as conn:
        counts = queries.audit_archive_counts(conn)
        assert counts == {"events": 4, "archived": 3, "unarchived": 1, "pending_batches": 0}
        assert counts["archived"] == queries.audit_count(conn, archived=True)
        # past the check budget the split is left out instead of slowing the page
        bounded = queries.audit_archive_counts(conn, max_checks=-1)
    assert bounded == {"events": 4, "archived": None, "unarchived": None, "pending_batches": 0}
    from firm.audit import schema

    with audit.engine.begin() as conn:  # an archived event edited afterwards no longer counts
        conn.execute(
            schema.audit_events.update().where(schema.audit_events.c.id == 1).values(action="x")
        )
    with audit.engine.connect() as conn:
        counts = queries.audit_archive_counts(conn)
        assert counts is not None and counts["archived"] == 2
        assert counts["archived"] == queries.audit_count(conn, archived=True)
        assert queries.audit_archive_counts(conn, max_checks=0)["archived"] is None
