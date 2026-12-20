"""The channels tab rendered from plain data: summary, per-hour chart, ranking, messages."""

from __future__ import annotations

import re
from datetime import timedelta
from pathlib import Path

from firm._core.clock import now_utc
from firm.ui import render
from firm.ui.app import DashboardApp, UIRequest

PARTS = ["channel"]


def _top(name: str, count: int, *, text: bool = True) -> dict:
    return {"channel": name, "count": count, "last": now_utc(), "filter": name if text else None}


def _message(name: str, payload: str) -> dict:
    return {"id": 1, "channel": name, "payload": payload, "created_at": now_utc(), "filter": name}


def test_duration_words_never_round_the_retention() -> None:
    assert render.duration_words(86400) == "1 day"
    assert render.duration_words(7 * 86400) == "7 days"
    assert render.duration_words(36 * 3600) == "36 hours"  # not "1 day"
    assert render.duration_words(90) == "90 seconds"
    assert render.duration_words(60) == "1 minute"


def test_hour_columns_scale_to_the_busiest_hour() -> None:
    columns = render._hour_columns([0, 5, 10, 1])
    assert [c["pct"] for c in columns] == [0, 50, 100, 10]
    assert columns[0]["title"] == "3h ago: 0 messages"
    assert columns[-1]["title"] == "the last hour: 1 message"
    assert [c["pct"] for c in render._hour_columns([0, 0])] == [0, 0]  # an idle day, no divide


def test_channel_page_leads_with_summary_chart_and_ranking() -> None:
    body = render.channel_page(
        PARTS,
        {"messages": 12, "channels": 2},
        [_top("room:1", 9), _top("room:2", 3)],
        [_message("room:1", "hello")],
        hourly=[0] * 22 + [4, 8],
        last_message=now_utc() - timedelta(minutes=3),
        trim_after="7 days",
        backend="PostgreSQL",
    )
    assert "12 messages buffered on 2 channels. Last message 3m ago." in body
    assert '<span class="tag">PostgreSQL</span>' in body
    assert "Trim messages older than 7 days" in body
    assert "Delete buffered messages older than 7 days?" in body
    assert "Last 24 hours" in body and "12 messages</span>" in body
    assert 'title="the last hour: 8 messages"' in body
    assert 'href="/channels?channel=room%3A1"' in body
    assert "All 2 channels" not in body  # both are already listed
    assert 'class="cards"' not in body


def test_channel_without_a_text_name_is_listed_but_not_linked() -> None:
    body = render.channel_page(
        PARTS,
        {"messages": 1, "channels": 1},
        [_top("b'\\xff'", 1, text=False)],
        [],
        hourly=[1],
    )
    assert '<li><span class="mono cut name"' in body


def test_channel_page_escapes_a_hostile_channel_and_filter() -> None:
    hostile = "<script>x</script>"
    body = render.channel_page(
        PARTS,
        {"messages": 1, "channels": 1},
        [_top(hostile, 1)],
        [_message(hostile, hostile)],
        hourly=[1],
        channel=hostile,
        channel_total=1,
    )
    assert "<script>x</script>" not in body
    assert '<span class="k">channel</span> <span class="v">&lt;script&gt;' in body


def test_empty_channels_page_keeps_the_trim_button_and_nothing_else() -> None:
    body = render.channel_page(PARTS, {"messages": 0, "channels": 0}, [], [])
    assert "No buffered messages." in body
    assert "Trim messages older than 1 day" in body
    assert "Busiest channels" not in body


# -- the message filter bar, served end to end ---------------------------------------------------


def _get(dash, query: str = "") -> str:
    response = DashboardApp(dash).handle(UIRequest("GET", "/channels", query=query))
    assert response.status == 200
    return response.body.decode()


def _hrefs(body: str) -> list[str]:
    return [h.replace("&amp;", "&") for h in re.findall(r'href="([^"]*)"', body)]


def test_filter_bar_shows_search_facets_and_the_count(dashboard, seed) -> None:
    seed.channel_message(channel=b"room:1", payload=b"hello")
    seed.channel_message(channel=b"room:2", payload=b"bye")
    body = _get(dashboard)
    assert '<div class="fbar channel-filters">' in body
    assert 'name="q"' in body and 'placeholder="Search payloads"' in body
    assert ">Channel<svg" in body and ">Sent<svg" in body
    for label in ("Last hour", "Last 6 hours", "Last 24 hours"):
        assert f">{label}</a>" in body
    assert 'href="/channels?sent=6h"' in body
    assert '<span class="fbar-count"><b>2</b> messages</span>' in body
    assert "Clear filters" not in body
    assert "search-note" not in body


def test_sent_filter_keeps_only_recent_messages_and_counts_them(dashboard, seed) -> None:
    seed.channel_message(payload=b"fresh", age_seconds=60)
    seed.channel_message(payload=b"stale", age_seconds=3 * 3600)
    body = _get(dashboard, "sent=1h&per_page=10&top_page=1&top_per_page=25")
    assert "fresh" in body and "stale" not in body
    assert "<b>1</b> of 2 messages" in body
    assert '<span class="k">sent</span> <span class="v">last hour</span>' in body
    assert 'aria-current="true">Last hour<svg' in body
    # removing the chip and clearing the filters keep the page size and the ranking's state
    assert "/channels?top_per_page=25&per_page=10" in _hrefs(body)
    assert "<b>1-1</b> of 1 messages" in body  # the pager counts the filtered set
    # a bogus window is ignored rather than failing the page
    assert "stale" in _get(dashboard, "sent=99h")


def test_channel_and_sent_filters_combine(dashboard, seed) -> None:
    seed.channel_message(channel=b"room:a", payload=b"a-new", age_seconds=60)
    seed.channel_message(channel=b"room:a", payload=b"a-old", age_seconds=3 * 3600)
    seed.channel_message(channel=b"room:b", payload=b"b-new", age_seconds=60)
    body = _get(dashboard, "channel=room%3Aa&sent=1h")
    assert "a-new" in body and "a-old" not in body and "b-new" not in body
    assert "<b>1</b> of 3 messages" in body
    hrefs = _hrefs(body)
    assert "/channels?sent=1h" in hrefs  # drop the channel chip, keep the time window
    assert "/channels?channel=room%3Aa" in hrefs  # drop the time chip, keep the channel
    assert "/channels" in hrefs  # Clear filters
    # the channel menu offers the busiest channels, keeping the other filters
    assert "/channels?channel=room%3Ab&sent=1h" in hrefs
    # the exact-name form carries the other state as hidden fields, never the page
    assert '<input type="hidden" name="sent" value="1h">' in body
    assert 'name="channel" value="room:a"' in body


def test_hour_columns_link_to_their_hour(dashboard, seed) -> None:
    seed.channel_message(payload=b"recent", age_seconds=30 * 60)
    seed.channel_message(payload=b"two-hours", age_seconds=150 * 60)
    body = _get(dashboard)
    columns = re.findall(r'<a href="(/channels\?[^"]*)" title="([^"]*)"', body)
    assert len(columns) == 24
    newest_href, newest_title = columns[-1]
    assert newest_title == "the last hour: 1 message"
    assert "since=" in newest_href and "until=" not in newest_href  # open-ended, like the bucket
    older_href, older_title = columns[-3]
    assert older_title == "2h ago: 1 message"
    assert "since=" in older_href and "until=" in older_href
    assert 'aria-label="2h ago: 1 message, show them"' in body
    # following the link lists exactly that hour, with a range chip
    query = older_href.split("?", 1)[1].replace("&amp;", "&")
    hour = _get(dashboard, query)
    assert "two-hours" in hour and "recent" not in hour
    assert "<b>1</b> of 2 messages" in hour
    assert re.search(r'<span class="k">sent</span> <span class="v">\w{3} \d+ \d\d:\d\d-', hour)
    # the chart counts every channel, so a column opens on every channel, whatever the filters
    filtered = _get(dashboard, "channel=room%3A9&q=x&per_page=10")
    column = re.findall(r'<a href="(/channels\?[^"]*)" title=', filtered)[-1]
    assert "channel=" not in column and "q=" not in column and "per_page=10" in column


def test_bad_time_and_search_values_do_not_fail_the_page(dashboard, seed) -> None:
    seed.channel_message(payload=b"hello")
    for query in ("since=abc", "until=-5", "since=99999999999999999999", "since=", "q="):
        body = _get(dashboard, query)
        assert "hello" in body
        assert "Clear filters" not in body
    body = _get(dashboard, "q=%ff")  # not UTF-8: decoded with a replacement char, no crash
    assert "No messages match these filters." in body


def test_payload_search_is_bounded_and_says_so(dashboard, seed, monkeypatch) -> None:
    monkeypatch.setattr(render, "CHANNEL_SEARCH_SCAN", 3)
    seed.channel_message(payload=b'{"text": "needle old"}')
    for i in range(3):
        seed.channel_message(payload=f'{{"n": {i}, "text": "needle"}}'.encode())
    seed.channel_message(payload=b"\xff not utf-8 needle")
    body = _get(dashboard, "q=needle")
    assert "needle old" not in body  # outside the newest three
    assert "<b>3</b> of 5 messages" in body
    assert "Searched only the newest 3 messages matching the other filters" in body
    assert "older messages were not searched" in body
    assert "exact and case-sensitive" in body
    assert "b&#39;\\xff not utf-8 needle&#39;" in body  # a binary payload still renders
    assert '<span class="k">payload</span> <span class="v">needle</span>' in body
    assert 'name="q" value="needle"' in body


def test_payload_search_within_a_channel_pages_the_matches(dashboard, seed) -> None:
    for i in range(4):
        seed.channel_message(channel=b"room:a", payload=f"hit {i}".encode())
    seed.channel_message(channel=b"room:a", payload=b"miss")
    seed.channel_message(channel=b"room:b", payload=b"hit elsewhere")
    body = _get(dashboard, "channel=room%3Aa&q=hit&per_page=10")
    assert "<b>4</b> of 6 messages" in body
    assert "hit elsewhere" not in body and "miss" not in body
    assert "Searched all 5 messages matching the other filters." in body
    # the search form keeps the channel and page size, but not the page
    assert '<input type="hidden" name="channel" value="room:a">' in body
    assert '<input type="hidden" name="per_page" value="10">' in body
    assert 'name="page"' not in body
    # a page past the last match is clamped back onto the matches
    body = _get(dashboard, "channel=room%3Aa&q=hit&per_page=10&page=9")
    assert "hit 0" in body and "<b>1-4</b> of 4 messages" in body


def test_non_text_channel_is_not_offered_in_the_channel_menu(dashboard, seed) -> None:
    seed.channel_message(channel=b"\xff\xfe", payload=b"binary-name")
    seed.channel_message(channel=b"room:1", payload=b"x")
    body = _get(dashboard, "q=binary")
    assert "binary-name" in body
    assert "channel=b%27" not in body
    menu = body.split('class="facet-menu"', 1)[1].split("</details>", 1)[0]
    assert "room:1" in menu and "\\xff" not in menu


def test_long_filter_values_cannot_widen_the_page() -> None:
    long_channel = "tenant:acme-corporation-international:notifications:user:0123456789abcdef"
    body = render.channel_page(
        PARTS,
        {"messages": 1, "channels": 1},
        [_top(long_channel, 1)],
        [_message(long_channel, "x")],
        hourly=[1],
        channel=long_channel,
        channel_total=1,
        q="x" * 200,
        search={"scanned": 1, "complete": True},
    )
    # every chip value sits in its own truncating span (see .channel-filters .filter-chip .v)
    assert body.count('<span class="v">') == 2
    css = (Path(render.__file__).parent / "static" / "style.css").read_text()
    assert ".channel-filters .filter-chip { max-width: 100%;" in css
    assert ".channel-filters .fsearch { flex-basis: 100%; }" in css  # own row below 640px
    assert "width: min(17rem, calc(100vw - 2rem))" in css  # the Channel menu fits 390px
    # the Sent menu sits right of Channel, so it is only as wide as its three labels
    assert ".channel-filters .facet-menu.narrow { width: max-content; min-width: 10rem;" in css
    assert '<div class="facet-menu narrow">' in body
