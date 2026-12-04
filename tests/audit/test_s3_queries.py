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
    key = next(
        key
        for key in storage.store.iter_keys(storage.layout.events)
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


def _time_index_reads(log: AuditLog, monkeypatch) -> list[int]:
    """Count the keys a query reads from the time indexes (a LIST returns up to 1,000)."""
    storage: Any = log.storage
    store = storage.store
    indexes = {storage.layout.time_desc, storage.layout.time_asc}
    read = [0]
    original = store.iter_keys

    def counting(prefix: str, **kwargs: Any):
        for key in original(prefix, **kwargs):
            read[0] += prefix in indexes
            yield key

    monkeypatch.setattr(store, "iter_keys", counting)
    return read


@pytest.mark.parametrize("direction", ["desc", "asc"])
@pytest.mark.parametrize(
    ("matches", "dropped", "page"),
    [(25, None, 25), (20, None, 20), (25, 0, 24)],
    ids=["a-full-page", "fewer-than-a-page", "one-match-gone"],
)
def test_filtered_time_page_stops_after_the_last_match(
    s3_log, monkeypatch, direction, matches, dropped, page
):
    # The matches come first in the walk's direction, then 200 other events: the page is done
    # once every filter entry has been seen, so the rest of the time index stays unread.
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
    read = _time_index_reads(s3_log, monkeypatch)
    rows = queries.audit_search(s3_log, action="rare.action", sort="created_at", dir=direction)
    assert [row["id"] for row in rows] == _expected(
        s3_log, "created_at", direction, action="rare.action"
    )
    assert len(rows) == page
    assert read[0] <= matches + 1  # +1: an ascending run of equal stamps ends one key later
