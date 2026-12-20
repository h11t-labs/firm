"""The cache tab: summary line, space by key prefix, the filter bar and the entries table."""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import timedelta
from html import unescape

import pytest
from sqlalchemy import create_engine, insert

from firm._core.clock import now_utc
from firm.cache import schema as cache_schema
from firm.cache.keys import key_hash
from firm.ui import build_dashboard, render
from firm.ui.app import DashboardApp, UIRequest, static_dir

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


# -- the filter bar, through the app -----------------------------------------------------------


class CacheSite:
    """A dashboard over a cache-only SQLite database, with rows inserted directly."""

    def __init__(self, url: str) -> None:
        engine = create_engine(url)
        cache_schema.create_all(engine)
        engine.dispose()
        self.dash = build_dashboard(cache_url=url)
        assert self.dash.cache is not None
        self.app = DashboardApp(self.dash)

    def add(self, key: bytes, size: int, *, age: timedelta = timedelta(0)) -> None:
        assert self.dash.cache is not None
        with self.dash.cache.engine.begin() as conn:
            conn.execute(
                insert(cache_schema.entries).values(
                    key=key,
                    value=b"v",
                    key_hash=key_hash(key),
                    byte_size=size,
                    created_at=now_utc() - age,
                )
            )

    def get(self, query: str = "") -> str:
        response = self.app.handle(UIRequest("GET", "/cache", query=query))
        assert response.status == 200
        return response.body.decode()


@pytest.fixture
def site(tmp_path) -> Iterator[CacheSite]:
    s = CacheSite(f"sqlite:///{tmp_path / 'cache.db'}")
    try:
        yield s
    finally:
        s.dash.close()


def _keys(body: str) -> list[str]:
    """The keys listed in the entries table, in order."""
    return [
        unescape(k)
        for k in re.findall(r'<th scope="row"><span class="mono cut" title="([^"]*)"', body)
    ]


def _seed(site: CacheSite) -> None:
    site.add(b"views/products/1/a", 200_000, age=timedelta(hours=3))
    site.add(b"views/products/2/a", 5_000)
    site.add(b"sessions/abc", 50_000, age=timedelta(days=2))
    site.add(b"api/responses/x", 500)
    site.add(b"\xff\xfe/products", 300)


def test_the_bar_offers_search_prefix_size_and_created(site: CacheSite) -> None:
    _seed(site)
    body = site.get()
    assert '<input type="search" name="q" value="" placeholder="Search keys">' in body
    assert '<form class="cache-search" method="get" action="/cache" role="search">' in body
    for facet in ("Prefix", "Size", "Created"):
        assert f'<summary class="btn">{facet}<svg' in body
    # The prefix menu lists the prefixes found, with their entry counts.
    assert 'href="/cache?prefix=views%2Fproducts%2F"' in body
    assert 'href="/cache?size=10k-100k"' in body and "10\u2013100 KiB" in body
    assert 'href="/cache?age=1h"' in body and "older than 7 days" in body
    # Unfiltered: just the count, no chips and no "Clear filters".
    assert '<span class="fbar-count"><b>5</b> entries</span>' in body
    assert "filter-chip" not in body and "Clear filters" not in body


def test_search_narrows_the_list_and_shows_a_removable_chip(site: CacheSite) -> None:
    _seed(site)
    body = site.get("q=products")
    assert _keys(body) == ["b'\\xff\\xfe/products'", "views/products/2/a", "views/products/1/a"]
    assert '<b>3</b> of 5 entries · <a href="/cache">Clear filters</a>' in body
    assert 'value="products"' in body
    chip = '<a class="filter-chip" href="/cache" title="Remove this filter">'
    assert chip + '<span class="k">search</span>' in body
    assert "searched the" not in body  # the window held every entry


def test_prefix_size_and_age_filters(site: CacheSite) -> None:
    _seed(site)
    prefix = site.get("prefix=views%2Fproducts%2F")
    assert _keys(prefix) == ["views/products/2/a", "views/products/1/a"]
    assert '<span class="k">prefix</span> <span class="cut mono">views/products/</span>' in prefix
    # The active option is checked and its link removes the filter.
    assert '<a href="/cache" class="active" aria-current="true">' in prefix

    size = site.get("size=10k-100k")
    assert _keys(size) == ["sessions/abc"]
    assert '<span class="k">size</span> <span class="cut">10\u2013100 KiB</span>' in size
    assert "<b>1</b> of 5 entries" in size

    recent = site.get("age=1h")
    assert set(_keys(recent)) == {
        "views/products/2/a",
        "api/responses/x",
        "b'\\xff\\xfe/products'",
    }
    older = site.get("age=gt1d")
    assert _keys(older) == ["sessions/abc"]
    assert '<span class="k">created</span> <span class="cut">older than 1 day</span>' in older

    both = site.get("prefix=views%2F&size=1k-10k")
    assert _keys(both) == ["views/products/2/a"]
    # Each chip drops only its own filter.
    assert 'href="/cache?size=1k-10k" title="Remove this filter"' in both
    assert 'href="/cache?prefix=views%2F" title="Remove this filter"' in both


def test_a_prefix_filter_matches_every_key_that_starts_with_it(site: CacheSite) -> None:
    # The legend groups user:42:x under "user:" and user:profile:1 under "user:profile:"; the
    # filter is a plain starts-with, so "user:" also lists the nested group.
    site.add(b"user:42:x", 100)
    site.add(b"user:profile:1", 100)
    site.add(b"users/9", 100)
    assert set(_keys(site.get("prefix=user%3A"))) == {"user:42:x", "user:profile:1"}


def test_unknown_presets_are_ignored(site: CacheSite) -> None:
    _seed(site)
    body = site.get("size=huge&age=forever&q=")
    assert "filter-chip" not in body and len(_keys(body)) == 5


def test_filters_survive_sorting_paging_and_page_size(site: CacheSite) -> None:
    for i in range(30):
        site.add(f"views/p/{i:02d}".encode(), 100 + i)
    site.add(b"other/x", 10)
    body = site.get("prefix=views%2F&sort=size&per_page=10&page=2")
    assert len(_keys(body)) == 10
    assert _keys(body)[0] == "views/p/19"  # page 2 of the largest first
    assert "<b>30</b> of 31 entries" in body
    # The pager counts the filtered set and keeps the filter and the sort.
    assert 'href="/cache?prefix=views%2F&sort=size&page=3&per_page=10"' in body
    assert "/cache?prefix=views%2F&sort=size&page=4" not in body
    # Sort links, page sizes and the search form all carry it.
    assert 'href="/cache?prefix=views%2F&sort=size&dir=asc&per_page=10">Size ↓' in body
    assert 'href="/cache?prefix=views%2F&per_page=10">Created' in body
    assert 'href="/cache?prefix=views%2F&sort=size">25' in body
    for name, value in (("prefix", "views/"), ("sort", "size"), ("per_page", "10")):
        assert f'<input type="hidden" name="{name}" value="{value}">' in body
    assert 'name="page"' not in body  # a new search starts on page 1
    # "Clear filters" keeps the view settings.
    assert 'href="/cache?sort=size&per_page=10">Clear filters' in body


def test_a_page_past_the_filtered_total_clamps(site: CacheSite) -> None:
    _seed(site)
    body = site.get("q=products&page=9")
    assert len(_keys(body)) == 3
    body = site.get("size=lt1k&page=9")
    assert set(_keys(body)) == {"api/responses/x", "b'\\xff\\xfe/products'"}


def test_no_match_keeps_the_bar_and_says_so(site: CacheSite) -> None:
    _seed(site)
    body = site.get("q=nothing-like-this")
    assert "No cache entries match." in body
    assert "<b>0</b> of 5 entries" in body and "Clear filters" in body


def test_the_note_names_the_window_when_the_cache_outgrows_it(
    site: CacheSite, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(render, "CACHE_SPACE_SAMPLE", 3)
    _seed(site)
    body = site.get("q=products")
    assert "<b>2</b> of 5 entries · searched the 3 largest entries · <a" in body
    assert _keys(body) == ["views/products/2/a", "views/products/1/a"]
    # A size-only filter is exact through the index, so it carries no note.
    assert "searched the" not in site.get("size=lt1k")
    # With a size filter too, the window is the largest entries of that size.
    for i in range(4):
        site.add(f"small/{i}".encode(), 10 + i)
    assert "searched the 3 largest entries of that size" in site.get("q=small&size=lt1k")


def test_hostile_and_non_utf8_input_is_escaped_and_still_renders(site: CacheSite) -> None:
    _seed(site)
    hostile = site.get("q=%3Cscript%3Ex%3C%2Fscript%3E")
    assert "<script>x</script>" not in hostile
    assert 'value="&lt;script&gt;x&lt;/script&gt;"' in hostile
    assert '<span class="cut mono">&lt;script&gt;x&lt;/script&gt;</span>' in hostile
    assert 'href="/cache?q=%3Cscript%3Ex%3C%2Fscript%3E&size=lt1k"' in hostile

    # Bytes that are not UTF-8 in the query string still render, and the links stay valid.
    garbled = site.get("q=%ff&prefix=%fe")
    assert "filter-chip" in garbled
    assert re.search(r'href="/cache\?q=%EF%BF%BD&prefix=%EF%BF%BD&size=lt1k"', garbled)


def test_legend_prefixes_link_to_their_entries(site: CacheSite) -> None:
    _seed(site)
    body = site.get("sort=size")
    assert (
        '<a href="/cache?prefix=views%2Fproducts%2F&sort=size" title="Show the views/products/'
        ' entries">' in body
    )
    # "everything else" is not one prefix, so it is not a link.
    assert re.search(r'<div><span class="l"><span class="dot rest">', body)
    assert _keys(site.get("prefix=views%2Fproducts%2F")) == [
        "views/products/2/a",
        "views/products/1/a",
    ]


def test_the_bar_wraps_on_a_phone() -> None:
    # At 390px the search takes a row of its own and a facet menu opens from the bar's left edge
    # at the bar's width, so nothing runs past the viewport; the table scrolls inside .tw.
    css = (static_dir() / "style.css").read_text()
    narrow = css[css.index(".cache-fbar { position: relative; }") :]
    narrow = narrow[narrow.index("@media (max-width: 640px)") :]
    narrow = narrow[: narrow.index("\n}\n")]
    assert ".cache-search { flex: 1 1 100%; }" in narrow
    assert ".cache-fbar .cache-facet { position: static; }" in narrow
    assert ".cache-fbar .cache-facet .facet-menu { width: 100%; }" in narrow
    assert ".fbar { display: flex; flex-wrap: wrap;" in css
    assert ".cache-search input { flex: 1; min-width: 0; width: 100%;" in css
