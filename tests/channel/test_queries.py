"""Specs for the read-query surface (:mod:`firm.channel.queries`)."""

from __future__ import annotations

from datetime import timedelta

import pytest
from sqlalchemy import insert

from firm._core.clock import now_utc
from firm.channel import Channel, queries, schema
from firm.channel.keys import channel_hash


def message(
    channel: Channel,
    *,
    name: bytes = b"room:1",
    payload: bytes = b"hello",
    age_seconds: float = 0.0,
) -> None:
    """Buffer one message directly, so the read layer can be exercised without a subscriber."""
    with channel.engine.begin() as conn:
        conn.execute(
            insert(schema.messages).values(
                channel=name,
                payload=payload,
                channel_hash=channel_hash(name),
                created_at=now_utc() - timedelta(seconds=age_seconds),
            )
        )


def test_channel_stats_top_and_recent(channel: Channel) -> None:
    message(channel, name=b"room:1", payload=b"x")
    message(channel, name=b"room:1", payload=b"y")
    message(channel, name=b"room:2", payload=b"z")
    with channel.engine.connect() as conn:
        stats = queries.channel_stats(conn)
        top = queries.channel_top(conn)
        recent = queries.channel_recent(conn)
    assert stats["messages"] == 3
    assert stats["channels"] == 2
    assert top[0]["channel"] == b"room:1"  # busiest first
    assert top[0]["count"] == 2
    assert recent[0]["payload"] == b"z"  # most recent first


def test_channel_names_and_payloads_are_bytes(channel: Channel) -> None:
    # The contract is bytes on every backend — MySQL hands the driver's memoryview back otherwise.
    message(channel, name=b"room:1", payload=b"x")
    with channel.engine.connect() as conn:
        (top,) = queries.channel_top(conn)
        (recent,) = queries.channel_recent(conn)
    assert type(top["channel"]) is bytes
    assert type(recent["channel"]) is bytes
    assert type(recent["payload"]) is bytes


def test_channel_top_paginates(channel: Channel) -> None:
    for i in range(30):
        # channel i gets (30 - i) messages, so channels are strictly busiest-first ordered
        for _ in range(30 - i):
            message(channel, name=f"room:{i:02d}".encode(), payload=b"x")
    with channel.engine.connect() as conn:
        page1 = queries.channel_top(conn, limit=10, offset=0)
        page2 = queries.channel_top(conn, limit=10, offset=10)
    assert [t["channel"] for t in page1] == [f"room:{i:02d}".encode() for i in range(0, 10)]
    assert [t["channel"] for t in page2] == [f"room:{i:02d}".encode() for i in range(10, 20)]


def test_channel_recent_paginates(channel: Channel) -> None:
    for i in range(30):
        message(channel, name=b"room:1", payload=f"m{i:02d}".encode())
    with channel.engine.connect() as conn:
        newest_first = [m["id"] for m in queries.channel_recent(conn, limit=30)]
        page1 = queries.channel_recent(conn, limit=10, offset=0)
        page2 = queries.channel_recent(conn, limit=10, offset=10)
    assert [m["id"] for m in page1] == newest_first[0:10]
    assert [m["id"] for m in page2] == newest_first[10:20]


def test_reads_reject_a_negative_window(channel: Channel) -> None:
    with channel.engine.connect() as conn:
        with pytest.raises(ValueError, match="limit"):
            queries.channel_top(conn, limit=-1)
        with pytest.raises(ValueError, match="offset"):
            queries.channel_top(conn, offset=-1)
        with pytest.raises(ValueError, match="limit"):
            queries.channel_recent(conn, limit=-1)
        with pytest.raises(ValueError, match="offset"):
            queries.channel_recent(conn, offset=-1)


def test_channel_messages_and_count_are_scoped_to_one_channel(channel: Channel) -> None:
    message(channel, name=b"room:1", payload=b"first")
    message(channel, name=b"room:2", payload=b"other")
    message(channel, name=b"room:1", payload=b"second")
    with channel.engine.connect() as conn:
        rows = queries.channel_messages(conn, b"room:1")
        paged = queries.channel_messages(conn, b"room:1", limit=1, offset=1)
        count = queries.channel_message_count(conn, b"room:1")
        missing = queries.channel_message_count(conn, b"room:404")
    assert [row["payload"] for row in rows] == [b"second", b"first"]  # newest first
    assert {row["channel"] for row in rows} == {b"room:1"}
    assert [row["payload"] for row in paged] == [b"first"]
    assert (count, missing) == (2, 0)
    with channel.engine.connect() as conn, pytest.raises(ValueError, match="limit must be >= 0"):
        queries.channel_messages(conn, b"room:1", limit=-1)


def test_channel_hourly_buckets_the_recent_hours_oldest_first(channel: Channel) -> None:
    message(channel, age_seconds=10)  # this hour
    message(channel, age_seconds=30 * 60)  # this hour
    message(channel, age_seconds=90 * 60)  # one hour back
    message(channel, age_seconds=23.5 * 3600)  # the oldest bucket
    message(channel, age_seconds=30 * 3600)  # outside the window
    with channel.engine.connect() as conn:
        hourly = queries.channel_hourly(conn, now_utc())
        short = queries.channel_hourly(conn, now_utc(), hours=2)
    assert len(hourly) == 24
    assert (hourly[0], hourly[-2], hourly[-1]) == (1, 1, 2)
    assert sum(hourly) == 4
    assert short == [1, 2]
    with channel.engine.connect() as conn, pytest.raises(ValueError, match="hours must be >= 1"):
        queries.channel_hourly(conn, now_utc(), hours=0)


def test_channel_last_message_at(channel: Channel) -> None:
    with channel.engine.connect() as conn:
        assert queries.channel_last_message_at(conn) is None
    message(channel, age_seconds=3600)
    message(channel, age_seconds=60)
    message(channel, age_seconds=7200)  # written last, but not the newest by time
    with channel.engine.connect() as conn:
        last = queries.channel_last_message_at(conn)
    assert last is not None
    assert 50 < (now_utc() - last.replace(tzinfo=now_utc().tzinfo)).total_seconds() < 70


def test_channel_filter_narrows_by_channel_and_a_half_open_time_range(channel: Channel) -> None:
    message(channel, name=b"room:1", payload=b"old", age_seconds=3 * 3600)
    message(channel, name=b"room:1", payload=b"mid", age_seconds=90 * 60)
    message(channel, name=b"room:2", payload=b"mid-other", age_seconds=80 * 60)
    message(channel, name=b"room:1", payload=b"new", age_seconds=10)
    now = now_utc()
    two_hours_ago, one_hour_ago = now - timedelta(hours=2), now - timedelta(hours=1)
    with channel.engine.connect() as conn:
        everything = queries.channel_filter_messages(conn)
        hour = queries.channel_filter_messages(conn, since=two_hours_ago, until=one_hour_ago)
        hour_one = queries.channel_filter_messages(
            conn, channel=b"room:1", since=two_hours_ago, until=one_hour_ago
        )
        recent = queries.channel_filter_messages(conn, since=one_hour_ago)
        paged = queries.channel_filter_messages(conn, channel=b"room:1", limit=1, offset=1)
        counts = (
            queries.channel_filter_count(conn),
            queries.channel_filter_count(conn, since=two_hours_ago, until=one_hour_ago),
            queries.channel_filter_count(conn, channel=b"room:1", until=one_hour_ago),
        )
    assert [m["payload"] for m in everything] == [b"new", b"mid-other", b"mid", b"old"]
    assert [m["payload"] for m in hour] == [b"mid-other", b"mid"]
    assert [m["payload"] for m in hour_one] == [b"mid"]
    assert [m["payload"] for m in recent] == [b"new"]
    assert [m["payload"] for m in paged] == [b"mid"]
    assert counts == (4, 2, 2)
    # until is exclusive and since inclusive, so back-to-back ranges never count a row twice
    at = everything[0]["created_at"]
    with channel.engine.connect() as conn:
        assert queries.channel_filter_count(conn, since=at) == 1
        assert queries.channel_filter_count(conn, since=at - timedelta(hours=4), until=at) == 3


def test_channel_search_matches_payload_bytes_within_the_filters(channel: Channel) -> None:
    message(channel, name=b"room:1", payload=b'{"text": "hello"}', age_seconds=7200)
    message(channel, name=b"room:2", payload=b'{"text": "hello there"}')
    message(channel, name=b"room:1", payload=b'{"text": "bye"}')
    message(channel, name=b"room:1", payload=b"\xff\xfe hello \x00")  # not UTF-8, still searched
    message(channel, name=b"room:1", payload=b"HELLO")  # exact bytes: case matters
    with channel.engine.connect() as conn:
        found = queries.channel_search(conn, b"hello")
        one = queries.channel_search(conn, b"hello", channel=b"room:1")
        recent = queries.channel_search(conn, b"hello", since=now_utc() - timedelta(hours=1))
        paged = queries.channel_search(conn, b"hello", limit=1, offset=1)
    assert [m["payload"] for m in found["messages"]] == [
        b"\xff\xfe hello \x00",
        b'{"text": "hello there"}',
        b'{"text": "hello"}',
    ]
    assert (found["matches"], found["scanned"], found["complete"]) == (3, 5, True)
    assert type(found["messages"][0]["channel"]) is bytes
    assert one["matches"] == 2 and one["scanned"] == 4
    assert recent["matches"] == 2 and recent["scanned"] == 4
    assert [m["payload"] for m in paged["messages"]] == [b'{"text": "hello there"}']
    assert paged["matches"] == 3


def test_channel_search_reads_only_the_newest_scan_messages(channel: Channel) -> None:
    message(channel, payload=b"needle in an old message")
    for i in range(4):
        message(channel, payload=f"hay {i}".encode())
    with channel.engine.connect() as conn:
        bounded = queries.channel_search(conn, b"needle", scan=4)
        exact = queries.channel_search(conn, b"needle", scan=5)
    # the old match is outside the newest four, and the result says the scan stopped short
    assert (bounded["matches"], bounded["scanned"], bounded["complete"]) == (0, 4, False)
    assert bounded["messages"] == []
    # a bound that covers every candidate exactly is complete
    assert (exact["matches"], exact["scanned"], exact["complete"]) == (1, 5, True)


def test_channel_search_rejects_bad_input(channel: Channel) -> None:
    with channel.engine.connect() as conn:
        with pytest.raises(ValueError, match="needle must not be empty"):
            queries.channel_search(conn, b"")
        with pytest.raises(ValueError, match="scan must be >= 1"):
            queries.channel_search(conn, b"x", scan=0)
        with pytest.raises(ValueError, match="limit must be >= 0"):
            queries.channel_search(conn, b"x", limit=-1)
        with pytest.raises(ValueError, match="offset must be >= 0"):
            queries.channel_filter_messages(conn, offset=-1)
