"""Specs for the read-query surface (:mod:`firm.cache.queries`)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import insert

from firm._core.clock import now_utc
from firm.cache import Cache, queries, schema
from firm.cache.keys import key_hash


def cache_entry(cache: Cache, *, key: bytes = b"user:1", value: bytes = b"payload") -> None:
    """Insert one entry directly — the read layer never decodes the value, so a plain Core insert
    is enough and keeps the row shape explicit."""
    with cache.engine.begin() as conn:
        conn.execute(
            insert(schema.entries).values(
                key=key,
                value=value,
                key_hash=key_hash(key),
                byte_size=len(key) + len(value) + 140,
                created_at=now_utc(),
            )
        )


def test_cache_stats_and_recent(cache: Cache) -> None:
    cache_entry(cache, key=b"a", value=b"1")
    cache_entry(cache, key=b"b", value=b"2")
    with cache.engine.connect() as conn:
        stats = queries.cache_stats(conn)
        recent = queries.cache_recent(conn)
    assert stats["entries"] == 2
    assert stats["estimated_size"] > 0
    assert {e["key"] for e in recent} == {b"a", b"b"}


def test_cache_recent_returns_keys_as_bytes(cache: Cache) -> None:
    # The contract is bytes on every backend — MySQL hands the driver's memoryview back otherwise.
    cache_entry(cache, key=b"a")
    with cache.engine.connect() as conn:
        (entry,) = queries.cache_recent(conn)
    assert type(entry["key"]) is bytes


def test_cache_recent_paginates(cache: Cache) -> None:
    for i in range(30):
        cache_entry(cache, key=f"k{i:02d}".encode())
    with cache.engine.connect() as conn:
        newest_first = [e["id"] for e in queries.cache_recent(conn, limit=30)]
        page1 = queries.cache_recent(conn, limit=10, offset=0)
        page2 = queries.cache_recent(conn, limit=10, offset=10)
    assert [e["id"] for e in page1] == newest_first[0:10]
    assert [e["id"] for e in page2] == newest_first[10:20]


def test_cache_recent_rejects_a_negative_window(cache: Cache) -> None:
    with cache.engine.connect() as conn:
        with pytest.raises(ValueError, match="limit"):
            queries.cache_recent(conn, limit=-1)
        with pytest.raises(ValueError, match="offset"):
            queries.cache_recent(conn, offset=-1)


def test_cache_entries_sorts_by_size_and_by_age(cache: Cache) -> None:
    with cache.engine.begin() as conn:
        for key, size in ((b"small", 10), (b"big", 300), (b"mid", 40)):
            conn.execute(
                insert(schema.entries).values(
                    key=key, value=b"v", key_hash=key_hash(key), byte_size=size
                )
            )
    with cache.engine.connect() as conn:
        largest = queries.cache_entries(conn, sort="size")
        smallest = queries.cache_entries(conn, sort="size", descending=False)
        newest = queries.cache_entries(conn)
        oldest = queries.cache_entries(conn, descending=False, limit=1)
    assert [row["key"] for row in largest] == [b"big", b"mid", b"small"]
    assert [row["key"] for row in smallest] == [b"small", b"mid", b"big"]
    assert [row["key"] for row in newest] == [b"mid", b"big", b"small"]
    assert [row["key"] for row in oldest] == [b"small"]
    assert set(largest[0]) == {"id", "key", "byte_size", "created_at"}


def test_cache_entries_rejects_an_unknown_sort_and_a_negative_window(cache: Cache) -> None:
    with cache.engine.connect() as conn:
        with pytest.raises(ValueError, match="sort must be one of"):
            queries.cache_entries(conn, sort="key")
        with pytest.raises(ValueError, match="limit must be >= 0"):
            queries.cache_entries(conn, limit=-1)


def test_cache_oldest_created_at(cache: Cache) -> None:
    with cache.engine.connect() as conn:
        assert queries.cache_oldest_created_at(conn) is None
    first = datetime(2026, 1, 1, tzinfo=UTC)
    with cache.engine.begin() as conn:
        for key, when in ((b"a", first), (b"b", first + timedelta(days=2))):
            conn.execute(
                insert(schema.entries).values(
                    key=key, value=b"v", key_hash=key_hash(key), byte_size=1, created_at=when
                )
            )
    with cache.engine.connect() as conn:
        oldest = queries.cache_oldest_created_at(conn)
    assert oldest is not None
    assert oldest.replace(tzinfo=UTC) == first


def _seed(cache: Cache, rows: list[tuple[bytes, int, datetime]]) -> None:
    with cache.engine.begin() as conn:
        for key, size, when in rows:
            conn.execute(
                insert(schema.entries).values(
                    key=key, value=b"v", key_hash=key_hash(key), byte_size=size, created_at=when
                )
            )


def test_cache_entries_and_count_narrow_to_a_size_range(cache: Cache) -> None:
    now = now_utc()
    _seed(cache, [(b"a", 10, now), (b"b", 100, now), (b"c", 1000, now), (b"d", 99, now)])
    with cache.engine.connect() as conn:
        mid = queries.cache_entries(conn, sort="size", min_byte_size=99, max_byte_size=1000)
        assert [r["key"] for r in mid] == [b"b", b"d"]  # min inclusive, max exclusive
        assert queries.cache_count(conn, min_byte_size=99, max_byte_size=1000) == 2
        assert queries.cache_count(conn, min_byte_size=1000) == 1
        assert queries.cache_count(conn, max_byte_size=11) == 1
        assert queries.cache_count(conn) == 4
        # Without bounds the listing is unchanged.
        assert len(queries.cache_entries(conn)) == 4


def test_cache_scan_filters_by_prefix_substring_and_age(cache: Cache) -> None:
    now = now_utc()
    _seed(
        cache,
        [
            (b"views/products/1", 500, now - timedelta(hours=2)),
            (b"views/products/2", 300, now),
            (b"views/home", 50, now),
            (b"sessions/abc", 400, now - timedelta(days=3)),
            (b"\xff\xfe/products", 20, now),
        ],
    )
    with cache.engine.connect() as conn:
        by_prefix = queries.cache_scan(conn, prefix=b"views/products/", sort="size")
        assert [e["key"] for e in by_prefix["entries"]] == [
            b"views/products/1",
            b"views/products/2",
        ]
        assert by_prefix["matches"] == 2
        assert by_prefix["scanned"] == 5 and by_prefix["complete"] is True

        # The substring matches raw bytes, so a non-UTF-8 key is found too.
        found = queries.cache_scan(conn, contains=b"products")
        assert [e["key"] for e in found["entries"]] == [
            b"\xff\xfe/products",
            b"views/products/2",
            b"views/products/1",
        ]  # newest first
        assert queries.cache_scan(conn, contains=b"PRODUCTS")["matches"] == 0  # case-sensitive

        recent = queries.cache_scan(conn, created_after=now - timedelta(hours=1))
        assert recent["matches"] == 3
        older = queries.cache_scan(conn, created_before=now - timedelta(hours=1))
        assert {e["key"] for e in older["entries"]} == {b"views/products/1", b"sessions/abc"}
        # An aware bound is compared as UTC.
        aware = queries.cache_scan(
            conn, created_after=(now - timedelta(hours=1)).replace(tzinfo=UTC)
        )
        assert aware["matches"] == 3

        combined = queries.cache_scan(
            conn, prefix=b"views/", contains=b"products", min_byte_size=400, sort="size"
        )
        assert [e["key"] for e in combined["entries"]] == [b"views/products/1"]
        assert combined["scanned"] == 2  # the size range is applied before the window

        paged = queries.cache_scan(conn, prefix=b"views/", limit=1, offset=1, sort="size")
        assert [e["key"] for e in paged["entries"]] == [b"views/products/2"]
        assert paged["matches"] == 3


def test_cache_scan_reads_only_the_largest_entries_and_says_so(cache: Cache) -> None:
    now = now_utc()
    _seed(cache, [(f"k{i}".encode(), i, now) for i in range(1, 6)])
    with cache.engine.connect() as conn:
        part = queries.cache_scan(conn, contains=b"k", window=3)
        assert part["scanned"] == 3 and part["complete"] is False
        assert {e["key"] for e in part["entries"]} == {b"k5", b"k4", b"k3"}
        # Exactly full is still complete: nothing was left unread.
        full = queries.cache_scan(conn, contains=b"k", window=5)
        assert full["complete"] is True and full["matches"] == 5


def test_cache_scan_rejects_bad_input(cache: Cache) -> None:
    with cache.engine.connect() as conn:
        with pytest.raises(ValueError, match="sort must be one of"):
            queries.cache_scan(conn, sort="key")
        with pytest.raises(ValueError, match="window must be >= 0"):
            queries.cache_scan(conn, window=-1)
        with pytest.raises(ValueError, match="offset must be >= 0"):
            queries.cache_scan(conn, offset=-1)
