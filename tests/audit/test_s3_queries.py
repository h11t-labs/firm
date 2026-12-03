"""The S3 dashboard read surface pages over exactly what it counts.

``audit_count`` and ``audit_search`` must agree: every counted event is reachable on some page,
no event shows on two pages, and an index entry whose event object is gone neither fills nor
shifts a page.
"""

from __future__ import annotations

from typing import Any

from firm.audit import AuditLog
from firm.audit.storage.s3 import queries


def _drop_event(log: AuditLog, event_id: int) -> None:
    """Delete one event object behind firm's back, leaving its index entries dangling."""
    storage: Any = log.storage
    key = next(
        key
        for key in storage.store.iter_keys(f"{storage.layout.root}ev/")
        if key.rsplit("/", 1)[-1].startswith(f"{event_id:020d}-")
    )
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
