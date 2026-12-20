"""The S3 dashboard read surface pages over exactly what it counts.

``audit_count`` and ``audit_search`` must agree: every counted event is reachable on some page,
no event shows on two pages, and an index entry whose event object is gone neither fills nor
shifts a page.
"""

from __future__ import annotations

from typing import Any

import pytest

from firm.audit import AuditLog
from firm.audit.storage.s3 import queries


def _drop_event(log: AuditLog, event_id: int) -> None:
    """Delete one event object behind firm's back, leaving its index entries dangling."""
    storage: Any = log.storage
    ref = next(r for r in storage.journal.entries() if r.id == event_id)
    key = storage.layout.event(ref.entry_id)
    storage.store.client.delete_objects(
        Bucket=storage.store.bucket, Delete={"Objects": [{"Key": key}]}
    )


def _all_pages(log: AuditLog, size: int, **filters: Any) -> list[int]:
    ids: list[int] = []
    offset = 0
    while page := queries.audit_search(log, limit=size, offset=offset, **filters):
        ids.extend(row["id"] for row in page)
        offset += size
    return ids


def _expected(log: AuditLog, sort: str, direction: str, **filters: Any) -> list[int]:
    """The SQL order: the sort column, then id descending as the tiebreak."""
    rows = log.history(**filters, limit=1000)
    if sort == "id":
        rows.sort(key=lambda row: row["id"], reverse=direction == "desc")
    else:
        rows.sort(key=lambda row: -row["id"])
        rows.sort(key=lambda row: row["created_at"], reverse=direction == "desc")
    return [row["id"] for row in rows]


def test_single_filter_pages_reach_every_counted_match(s3_log, monkeypatch):
    # A window smaller than the matches stands in for 10,001 events with one action.
    monkeypatch.setattr(queries, "SORT_WINDOW", 5)
    for i in range(9):
        s3_log.record("same.action", data={"i": i})
        s3_log.record("other.action")
    _drop_event(s3_log, 3)  # a match whose object is gone: neither counted nor paged
    count = queries.audit_count(s3_log, action="same.action")
    assert count == 8
    for sort in ("action", "actor", "subject", "correlation_id"):
        assert len(_all_pages(s3_log, 3, action="same.action", sort=sort)) == count
    for sort in ("id", "created_at"):
        for direction in ("desc", "asc"):
            ids = _all_pages(s3_log, 3, action="same.action", sort=sort, dir=direction)
            assert len(ids) == count
            assert ids == _expected(s3_log, sort, direction, action="same.action")


def test_unfiltered_pages_skip_missing_events_without_repeating(s3_log):
    for i in range(30):
        s3_log.record("e", data={"i": i})
    _drop_event(s3_log, 30)  # the newest event: first in the default order
    assert queries.audit_count(s3_log) == 29
    for sort in ("id", "created_at"):
        for direction in ("desc", "asc"):
            first = [row["id"] for row in queries.audit_search(s3_log, sort=sort, dir=direction)]
            second = [
                row["id"]
                for row in queries.audit_search(s3_log, sort=sort, dir=direction, offset=25)
            ]
            assert len(first) == 25 and len(second) == 4
            assert first + second == _expected(s3_log, sort, direction)


def _event_reads(log: AuditLog, monkeypatch) -> list[int]:
    storage: Any = log.storage
    original = storage.store.read
    read = [0]

    def counting(key, **kwargs):
        read[0] += key.startswith(storage.layout.events)
        return original(key, **kwargs)

    monkeypatch.setattr(storage.store, "read", counting)
    return read


@pytest.mark.parametrize("direction", ["desc", "asc"])
@pytest.mark.parametrize(
    ("matches", "dropped", "page"),
    [(25, None, 25), (20, None, 20), (25, 0, 24)],
    ids=["a-full-page", "fewer-than-a-page", "one-match-gone"],
)
def test_warm_filtered_time_page_fetches_only_the_page(
    s3_log, monkeypatch, direction, matches, dropped, page
):
    # Exercise matches at either end of the stream.
    first_in_walk = direction == "asc"
    if not first_in_walk:
        for _ in range(200):
            s3_log.record("other.action")
    for _ in range(matches):
        s3_log.record("rare.action")
    if first_in_walk:
        for _ in range(200):
            s3_log.record("other.action")
    if dropped is not None:
        rare = sorted(row["id"] for row in s3_log.history(action="rare.action", limit=1000))
        _drop_event(s3_log, rare[dropped])
    queries.audit_count(s3_log, action="rare.action")  # warm the derived search index
    read = _event_reads(s3_log, monkeypatch)
    rows = queries.audit_search(s3_log, action="rare.action", sort="created_at", dir=direction)
    assert read[0] == page
    assert [row["id"] for row in rows] == _expected(
        s3_log, "created_at", direction, action="rare.action"
    )
    assert len(rows) == page


def test_daily_and_action_counts_match_the_sql_shape(s3_log):
    from firm._core.clock import now_utc

    for action in ("b", "a", "b"):
        s3_log.record(action)
    now = now_utc()
    days = queries.audit_daily(s3_log, now)
    assert days is not None and len(days) == 7
    assert days[-1] == {"day": now.date(), "count": 3}
    assert sum(d["count"] for d in days) == queries.audit_stats(s3_log)["events"]
    assert queries.audit_actions(s3_log) == [
        {"action": "b", "count": 2, "last_event_at": None},
        {"action": "a", "count": 1, "last_event_at": None},
    ]
    assert [r["action"] for r in queries.audit_actions(s3_log, limit=1)] == ["b"]


def test_daily_counts_span_pages_and_give_up_past_the_read_budget(object_client, monkeypatch):
    from datetime import timedelta

    from firm._core.clock import now_utc
    from firm.audit import AuditLog, S3Storage

    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 4)
    now = now_utc().replace(hour=12)
    # Ten events over three days: with four to a page, the first two pages each span a midnight.
    ages = [2, 2, 2, 1, 1, 1, 1, 0, 0, 0]

    def storage() -> S3Storage:
        return S3Storage(
            "events", stream="00000000-0000-0000-0000-000000000001", client=object_client
        )

    with AuditLog(storage=storage()) as writer:
        for age in ages:
            writer.write(writer.prepare("a", created_at=now - timedelta(days=age)))
    with AuditLog(storage=storage()) as cold:
        days = queries.audit_daily(cold, now)
        assert days is not None
        assert [d["count"] for d in days] == [0, 0, 0, 0, 3, 4, 3]
        assert sum(d["count"] for d in days) == queries.audit_stats(cold)["events"]
        assert queries.audit_daily(cold, now, days=1) == [{"day": now.date(), "count": 3}]
        assert queries.audit_actions(cold) == [{"action": "a", "count": 10, "last_event_at": None}]
        assert queries.audit_seal_counts(cold, queries.row_integrity_context(cold)) is None
    monkeypatch.setattr(queries, "DAILY_PAGE_READS", 0)
    with AuditLog(storage=storage()) as cold:
        assert queries.audit_daily(cold, now) is None  # would have to read pages: no answer


def test_time_range_reads_only_the_edge_pages(object_client, monkeypatch):
    from datetime import timedelta

    from firm._core.clock import now_utc
    from firm.audit import AuditLog, S3Storage

    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 4)
    now = now_utc().replace(hour=12, microsecond=0)
    hours = [80, 79, 78, 77, 50, 49, 48, 47, 26, 25, 24, 23, 3, 2, 1, 0]  # four pages of four

    def storage() -> S3Storage:
        return S3Storage(
            "events", stream="00000000-0000-0000-0000-000000000001", client=object_client
        )

    with AuditLog(storage=storage()) as writer:
        for i, age in enumerate(hours):
            action = "even" if i % 2 == 0 else "odd"
            writer.write(writer.prepare(action, created_at=now - timedelta(hours=age)))
    since, until = now - timedelta(hours=48), now - timedelta(hours=1)
    expected = [h for h in hours if 1 < h <= 48]
    with AuditLog(storage=storage()) as cold:
        with queries.dashboard_snapshot(cold):
            start = object_client.request_count
            assert queries.audit_count(cold, since=since, until=until) == len(expected)
            # pages 2 and 4 straddle an edge and are read; page 3 counts from its summary
            ranged_reads = object_client.request_count - start
            assert queries.audit_count(cold, since=since, until=until, action="even") == 4
            assert queries.audit_count(cold, since=now - timedelta(hours=30)) == 8
        rows = queries.audit_search(cold, since=since, until=until, limit=50)
        assert len(rows) == len(expected)
        assert all(since <= r["created_at"] < until for r in rows)
        asc = queries.audit_search(cold, since=since, until=until, sort="created_at", dir="asc")
        assert [r["created_at"] for r in asc] == sorted(r["created_at"] for r in rows)
        assert queries.audit_archive_counts(cold) is None
    assert ranged_reads <= 2
