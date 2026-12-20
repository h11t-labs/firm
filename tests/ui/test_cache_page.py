"""The cache tab rendered from plain data: summary line, space by key prefix, entries table."""

from __future__ import annotations

from datetime import timedelta

from firm._core.clock import now_utc
from firm.ui import render

PARTS = ["cache"]


def _entry(key: bytes, size: int) -> dict:
    return {"id": 1, "key": key, "byte_size": size, "created_at": now_utc()}


def test_key_prefix_names_the_namespace_not_the_id() -> None:
    assert render.key_prefix(b"views/products/176-20261219/variants/aaa") == "views/products/"
    assert render.key_prefix(b"api/responses/catalog/v2/page-1") == "api/responses/"
    assert render.key_prefix(b"sessions/9f2c41d07be34a1b") == "sessions/"
    assert render.key_prefix(b"user:42:profile") == "user:"  # the id is not part of the prefix
    assert render.key_prefix(b"user:1") == "user:"
    assert render.key_prefix(b"homepage") is None  # no separator
    assert render.key_prefix(b"\xff\xfe\x09") is None  # not text


def test_cache_space_ranks_prefixes_by_bytes_and_folds_the_rest() -> None:
    largest = [
        _entry(b"views/products/1/a", 600),
        _entry(b"views/products/2/a", 300),
        _entry(b"sessions/a", 500),
        _entry(b"api/responses/x", 200),
        _entry(b"tiny/a", 30),
        _entry(b"homepage", 20),
        _entry(b"\xff\xfe", 10),
    ]
    space = render._cache_space(largest)
    assert [(s["label"], s["bytes"], s["count"]) for s in space] == [
        ("views/products/", 900, 2),
        ("sessions/", 500, 1),
        ("api/responses/", 200, 1),
        ("everything else", 60, 3),
    ]
    assert [s["cls"] for s in space] == ["p1", "p2", "p3", "rest"]
    assert render._cache_space([]) == []


def test_cache_page_leads_with_a_summary_and_the_space_bar() -> None:
    oldest = now_utc() - timedelta(days=4)
    entries = [{"id": 1, "key": "views/products/1/a", "byte_size": 2048, "created_at": now_utc()}]
    body = render.cache_page(
        PARTS,
        {"entries": 2, "estimated_size": 4096},
        entries,
        largest=[_entry(b"views/products/1/a", 2048), _entry(b"sessions/a", 2048)],
        oldest=oldest,
        backend="SQLite",
    )
    assert "2 entries using about 4.0 KiB, 2.0 KiB on average. Oldest entry 4d ago." in body
    assert '<span class="tag">SQLite</span>' in body
    assert "Where the space goes" in body
    assert "largest" not in body  # the bar covers every entry, so it carries no caveat
    assert 'title="views/products/"' in body and 'title="sessions/"' in body
    assert "Clear all entries" in body
    assert 'class="cards"' not in body


def test_cache_space_bar_says_when_it_covers_only_the_largest_entries() -> None:
    body = render.cache_page(
        PARTS,
        {"entries": 5000, "estimated_size": 10_000_000},
        [],
        largest=[_entry(b"views/a/b", 100), _entry(b"sessions/a", 50)],
    )
    assert "by key prefix · largest 2 entries only" in body


def test_cache_page_escapes_a_hostile_key_and_prefix() -> None:
    hostile = "<script>x</script>/a/b"
    body = render.cache_page(
        PARTS,
        {"entries": 1, "estimated_size": 10},
        [{"id": 1, "key": hostile, "byte_size": 10, "created_at": now_utc()}],
        largest=[_entry(hostile.encode(), 10)],
    )
    assert "<script>x</script>" not in body
    assert "&lt;script&gt;x&lt;" in body


def test_empty_cache_shows_no_bar_table_or_clear_button() -> None:
    body = render.cache_page(PARTS, {"entries": 0, "estimated_size": 0}, [])
    assert "No entries." in body
    assert "No cache entries." in body
    assert "Where the space goes" not in body
    assert "Clear all" not in body
