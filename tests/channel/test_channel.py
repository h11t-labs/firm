"""Broadcast / subscribe behavior specs."""

from __future__ import annotations

from collections.abc import Callable

import pytest
from sqlalchemy import Connection

import firm.channel.messages as messages_mod
from firm import channel as channel_pkg
from firm.channel import Channel, S3Channel


@pytest.fixture
def bus(contract_backend):
    factory = S3Channel if "bucket" in contract_backend else Channel
    source = factory(**contract_backend, polling_interval=0.01, auto_trim=False)
    try:
        yield source
    finally:
        source.close()


def test_broadcast_subscribe_roundtrip(bus: Channel | S3Channel, wait_for: Callable) -> None:
    received: list[bytes] = []
    bus.subscribe("room:1", received.append)
    bus.broadcast("room:1", b"hello")
    assert wait_for(lambda: received == [b"hello"])


def test_long_channel_name_roundtrips(bus: Channel | S3Channel, wait_for: Callable) -> None:
    # A channel name over the 1024-byte column bound is truncated with a hash suffix on both the
    # subscribe and broadcast paths, so it still matches itself end to end (mirrors the cache's
    # long-key roundtrip).
    name = "room:" + "x" * 5000
    received: list[bytes] = []
    bus.subscribe(name, received.append)
    bus.broadcast(name, b"hello")
    assert wait_for(lambda: received == [b"hello"])


def test_string_payload_is_utf8_encoded(bus: Channel | S3Channel, wait_for: Callable) -> None:
    received: list[bytes] = []
    bus.subscribe("room", received.append)
    bus.broadcast("room", "héllo")
    assert wait_for(lambda: received == ["héllo".encode()])


def test_only_subscribed_channel_receives(bus: Channel | S3Channel, wait_for: Callable) -> None:
    a: list[bytes] = []
    b: list[bytes] = []
    bus.subscribe("a", a.append)
    bus.subscribe("b", b.append)
    bus.broadcast("a", b"x")
    assert wait_for(lambda: a == [b"x"])
    assert b == []


def test_multiple_subscribers_same_channel(bus: Channel | S3Channel, wait_for: Callable) -> None:
    first: list[bytes] = []
    second: list[bytes] = []
    bus.subscribe("c", first.append)
    bus.subscribe("c", second.append)
    bus.broadcast("c", b"y")
    assert wait_for(lambda: first == [b"y"] and second == [b"y"])


def test_unsubscribe_removes_registered_callback(
    bus: Channel | S3Channel, wait_for: Callable
) -> None:
    received: list[bytes] = []
    callback = received.append
    bus.subscribe("d", callback)
    bus.unsubscribe("d", callback)
    bus.broadcast("d", b"z")
    # Nothing should ever arrive; confirm the channel stays empty across several poll cycles.
    assert not wait_for(lambda: received != [], timeout=0.3)


def test_messages_before_subscribe_are_not_delivered(
    channel: Channel, wait_for: Callable, stored: Callable
) -> None:
    channel.broadcast("e", b"old")
    assert wait_for(lambda: stored() == 1)  # "old" durably committed before we subscribe
    received: list[bytes] = []
    channel.subscribe("e", received.append)
    channel.broadcast("e", b"new")
    assert wait_for(lambda: received == [b"new"])


def test_ordered_delivery(bus: Channel | S3Channel, wait_for: Callable) -> None:
    received: list[bytes] = []
    bus.subscribe("f", received.append)
    for i in range(5):
        bus.broadcast("f", str(i).encode())
    assert wait_for(lambda: len(received) == 5)
    assert received == [b"0", b"1", b"2", b"3", b"4"]


def test_backlog_on_quiet_channel_not_replayed_to_later_subscriber(
    channel: Channel, wait_for: Callable, stored: Callable
) -> None:
    # The listener is running (subscribed to "a"), but "b" has no subscriber yet.
    channel.subscribe("a", [].append)
    channel.broadcast("b", b"old-on-b")
    assert wait_for(lambda: stored() == 1)  # "old-on-b" committed before we subscribe to "b"
    # Subscribing to "b" now must NOT replay the message broadcast before the subscription.
    received: list[bytes] = []
    channel.subscribe("b", received.append)
    channel.broadcast("b", b"new-on-b")
    assert wait_for(lambda: received == [b"new-on-b"])
    assert b"old-on-b" not in received


def test_resubscribe_does_not_replay_gap_messages(
    channel: Channel, wait_for: Callable, stored: Callable
) -> None:
    received: list[bytes] = []
    callback = received.append
    channel.subscribe("z", callback)
    channel.broadcast("z", b"m1")
    assert wait_for(lambda: received == [b"m1"])
    channel.unsubscribe("z", callback)
    channel.broadcast("z", b"gap")  # broadcast while "z" has no subscriber
    assert wait_for(lambda: stored() == 2)  # "gap" (2nd message) committed before resubscribe
    received.clear()
    channel.subscribe("z", callback)
    channel.broadcast("z", b"m2")
    assert wait_for(lambda: received == [b"m2"])
    assert b"gap" not in received


def test_subscriber_error_does_not_break_listener(
    bus: Channel | S3Channel, wait_for: Callable
) -> None:
    def boom(_payload: bytes) -> None:
        raise RuntimeError("subscriber blew up")

    good: list[bytes] = []
    bus.subscribe("e", boom)
    bus.subscribe("e", good.append)
    bus.broadcast("e", b"1")
    bus.broadcast("e", b"2")
    # The raising callback must not stop the sibling callback or the listener.
    assert wait_for(lambda: good == [b"1", b"2"])


def test_channel_hash_collision_dispatches_by_exact_channel(
    channel: Channel, wait_for: Callable, monkeypatch
) -> None:
    # Force every channel to share one hash, then confirm a colliding-but-different channel's
    # message is fetched (by hash) yet never delivered (dispatch is by exact channel bytes).
    import firm.channel.channel as channel_mod
    import firm.channel.messages as messages_mod

    monkeypatch.setattr(messages_mod, "channel_hash", lambda _channel: 12345)
    monkeypatch.setattr(channel_mod, "channel_hash", lambda _channel: 12345)

    received: list[bytes] = []
    channel.subscribe("A", received.append)
    channel.broadcast("B", b"for-B")  # same forced hash as "A", different channel
    channel.broadcast("A", b"for-A")
    assert wait_for(lambda: received == [b"for-A"])
    assert b"for-B" not in received


def test_listener_errors_reach_on_error(db_url, wait_for) -> None:
    """X-1: listener poll failures were dropped by the poller default; they now route to
    Channel(on_error=...)."""
    from unittest import mock

    seen: list[BaseException] = []
    ps = Channel(database_url=db_url, polling_interval=0.01, auto_trim=False, on_error=seen.append)
    try:
        ps.subscribe("room", lambda payload: None)
        with mock.patch(
            "firm.channel.channel.messages.fetch_since",
            side_effect=RuntimeError("listener-fail"),
        ):
            ps.broadcast("room", b"x")
            assert wait_for(lambda: any("listener-fail" in str(e) for e in seen))
    finally:
        ps.close()


# Upstream: test/adapters/*_adapter_test.rb shared example "long_identifiers".
# Broadcast/subscribe on a long channel name, and two near-identical long names (differing only in
# the final char) each deliver only their own message. Stresses the VARBINARY(1024) channel column
# width and the channel_hash routing.
def test_long_identifiers(bus: Channel | S3Channel, wait_for: Callable) -> None:
    long_name = "channel:" + ("a" * 116)  # ~124 chars, well under the 1024-byte column
    assert len(long_name) > 120

    received: list[bytes] = []
    bus.subscribe(long_name, received.append)
    bus.broadcast(long_name, b"payload")
    assert wait_for(lambda: received == [b"payload"])


def test_long_identifiers_near_identical_names_do_not_cross(
    bus: Channel | S3Channel, wait_for: Callable
) -> None:
    base = "channel:" + ("a" * 116)
    name_a = base + "X"  # differ only in the last character
    name_b = base + "Y"
    assert name_a != name_b and name_a[:-1] == name_b[:-1] and len(name_a) > 120

    a: list[bytes] = []
    b: list[bytes] = []
    bus.subscribe(name_a, a.append)
    bus.subscribe(name_b, b.append)
    bus.broadcast(name_a, b"for-a")
    bus.broadcast(name_b, b"for-b")
    assert wait_for(lambda: a == [b"for-a"] and b == [b"for-b"])
    # Neither long channel leaks into the other.
    assert b"for-b" not in a
    assert b"for-a" not in b


# Upstream: test/adapters/*_adapter_test.rb shared example
# "does not raise error when polling with no Active Record logger".
# firm uses no logging; ported as a smoke test that a full subscribe -> broadcast -> receive cycle
# completes without error (guards the poll/dispatch path).
def test_full_cycle_completes_without_error(bus: Channel | S3Channel, wait_for: Callable) -> None:
    received: list[bytes] = []
    bus.subscribe("smoke", received.append)
    bus.broadcast("smoke", b"ok")
    assert wait_for(lambda: received == [b"ok"])


# Upstream: test/adapters/*_adapter_test.rb shared example
# "retries after a connection failure and keeps listening".
# Make the listener's poll cycle hit a transient error ONCE, then recover, and assert a broadcast
# AFTER the failure is still delivered (proving the listener thread did not die). The poller loop in
# _core/poller.py catches poll() exceptions and continues; _dispatch_new calls
# messages.fetch_since, so wrapping that is the right seam.
def test_retries_after_failure_and_keeps_listening(
    channel: Channel, wait_for: Callable, monkeypatch
) -> None:
    real_fetch_since = messages_mod.fetch_since
    calls = {"n": 0}

    def flaky_fetch_since(conn, channel_hashes, after_id):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient connection failure")
        return real_fetch_since(conn, channel_hashes, after_id)

    monkeypatch.setattr(messages_mod, "fetch_since", flaky_fetch_since)

    received: list[bytes] = []
    channel.subscribe("retry", received.append)
    channel.broadcast("retry", b"after-failure")

    # The first poll raises; a later poll must still deliver the message.
    assert wait_for(lambda: received == [b"after-failure"])
    assert calls["n"] >= 2  # confirm the listener actually retried past the failing call

    monkeypatch.undo()  # restore the real fetch_since


# Upstream: test/solid_cable_test.rb "it has a version number".
def test_has_version_number() -> None:
    assert isinstance(channel_pkg.__version__, str)
    assert channel_pkg.__version__ != ""


def test_subscription_starts_after_prior_publications(bus, wait_for):
    seen = []
    bus.broadcast("topic", "before")
    bus.subscribe("topic", seen.append)
    bus.broadcast("topic", "after")
    assert wait_for(lambda: seen == [b"after"])


def test_binary_payload_is_lossless(bus, wait_for):
    seen = []
    bus.subscribe(b"topic", seen.append)
    bus.broadcast(b"topic", bytes(range(256)))
    assert wait_for(lambda: seen == [bytes(range(256))])


def test_explicit_trim_budget_across_topics(bus):
    bus.trim_batch_size = 2
    bus.message_retention = 0
    for i in range(5):
        bus.broadcast(str(i % 2), str(i))
    assert [bus.trim() for _ in range(4)] == [2, 2, 1, 0]


def test_late_subscriber_sees_only_new_messages_across_page_boundary(
    bus: Channel | S3Channel, wait_for: Callable
) -> None:
    first: list[bytes] = []
    late: list[bytes] = []
    bus.subscribe("ordered", first.append)
    messages = [str(i).encode() for i in range(130)]
    for payload in messages[:127]:
        bus.broadcast("ordered", payload)
    bus.subscribe("ordered", late.append)
    for payload in messages[127:]:
        bus.broadcast("ordered", payload)
    assert wait_for(lambda: first == messages and late == messages[127:])


def test_ordered_batch_crosses_page_boundary(bus: Channel | S3Channel, wait_for: Callable) -> None:
    seen: list[bytes] = []
    bus.subscribe("batch", seen.append)
    bus.broadcast_many("batch", [b"a"] * 127)
    bus.broadcast_many("batch", ["b", b"c"])
    assert wait_for(lambda: seen == [b"a"] * 127 + [b"b", b"c"], timeout=10)
    with pytest.raises(ValueError):
        bus.broadcast_many("batch", [b"d"] * 129)


@pytest.mark.parametrize("active", [False, True])
def test_subscribe_during_interleaved_batch(
    channel: Channel, backend: str, monkeypatch: pytest.MonkeyPatch, active: bool
) -> None:
    """A lower uncommitted id belongs to the same batch as the following higher id."""
    from firm.channel.channel import Listener

    monkeypatch.setattr(Listener, "start", lambda self: None)
    received = []
    if active:
        channel.subscribe("room", lambda _: None)
    if backend == "sqlite":
        # SQLite serializes writers. Simulate an id gap filled after subscribe.
        from sqlalchemy import insert

        from firm.channel.keys import channel_hash
        from firm.channel.schema import messages

        def write(ident: int, payload: bytes) -> None:
            with channel.engine.begin() as conn:
                conn.execute(
                    insert(messages).values(
                        id=ident,
                        channel=b"room",
                        channel_hash=channel_hash(b"room"),
                        payload=payload,
                    )
                )

        write(2, b"old")
        channel.subscribe("room", received.append)
        write(1, b"a")
        write(3, b"b")
    else:
        original = messages_mod.insert_message

        def interleave(conn: Connection, name: bytes, data: bytes) -> None:
            original(conn, name, data)
            if data == b"a":
                channel.broadcast("room", b"old")
                channel.subscribe("room", received.append)

        monkeypatch.setattr(messages_mod, "insert_message", interleave)
        channel.broadcast_many("room", [b"a", b"b"])
    channel._dispatch_new()
    channel._dispatch_new()
    assert received == [b"a", b"b"]
