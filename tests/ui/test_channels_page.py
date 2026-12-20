"""The channels tab rendered from plain data: summary, per-hour chart, ranking, messages."""

from __future__ import annotations

from datetime import timedelta

from firm._core.clock import now_utc
from firm.ui import render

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
    assert "channel: &lt;script&gt;" in body


def test_empty_channels_page_keeps_the_trim_button_and_nothing_else() -> None:
    body = render.channel_page(PARTS, {"messages": 0, "channels": 0}, [], [])
    assert "No buffered messages." in body
    assert "Trim messages older than 1 day" in body
    assert "Busiest channels" not in body
