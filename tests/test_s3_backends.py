"""Cross-instance contracts for the optional S3 backends."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from threading import Event
from unittest.mock import patch

import pytest

from firm._core.clock import now_utc
from firm._core.s3.objects import ObjectConflict
from firm.cache import S3Cache, generate_key
from firm.channel import S3Channel
from firm.queue import S3Queue, job
from tests.audit.conftest import MemoryS3, S3Error


@pytest.fixture
def client():
    return MemoryS3()


def test_cache_methods_and_isolation(client):
    with S3Cache("b", client=client) as cache, S3Cache("b", client=client, prefix="other") as other:
        assert cache.set("a", None, unless_exist=True)
        assert not cache.set(b"a", 1, unless_exist=True)
        assert cache.exist("a") and cache.fetch("a", 3) is None
        assert cache.fetch("a", lambda: 5, force=True) == 5
        assert cache.fetch("b", None, skip_nil=True) is None and not cache.exist("b")
        cache.set_multi({"x": 1, "y": 2})
        assert cache.get_multi(["x", "z"]) == {"x": 1, "z": None}
        assert cache.fetch_multi(["x", "z"], lambda key: key) == {"x": 1, "z": "z"}
        other.set("x", 4)
        assert cache.delete_multi(["a", "a", "z"]) == 2
        assert cache.clear() == 2
        assert other.get("x") == 4


def test_cache_expiry_and_concurrent_replace(client):
    cache = S3Cache("b", client=client, max_age=1)
    cache.set("old", "old")
    cache.set("replace", 99)
    delete = client.delete_object

    def race(**kwargs):
        cache.set("old", "current")
        return delete(**kwargs)

    with patch("firm.cache.s3.now_utc", return_value=now_utc() + timedelta(days=1)):
        assert cache.get("old") is None
        assert cache.set("replace", 3, unless_exist=True)
        with patch.object(client, "delete_object", race):
            assert cache.expire() == 0
        assert cache.get("old") == "current"
    with patch("firm.cache.s3.now_utc", return_value=now_utc() + timedelta(days=2)):
        assert cache.expire() == 2


def test_encrypted_cache_and_failed_reads(client):
    errors = []
    cache = S3Cache("bucket", client=client, encrypt_key=generate_key(), on_error=errors.append)
    cache.set("a", "private")
    assert cache.get("a") == "private"
    assert S3Cache("bucket", client=client).get("a") is None
    client.fail_key = "entries"
    assert cache.get("a") is None and len(errors) == 1
    with pytest.raises(S3Error):
        cache.fetch("a", "fallback")


def test_no_automatic_replay_after_unknown_outcome(client):
    cache = S3Cache("b", client=client)
    client.fail_after_put = True
    with pytest.raises(TimeoutError):
        cache.increment("n")
    assert cache.get("n") == 1


def test_atomic_cache_updates(client):
    caches = [S3Cache("b", client=client) for _ in range(6)]
    with ThreadPoolExecutor(6) as pool:
        assert sum(pool.map(lambda c: c.set("n", 0, unless_exist=True), caches)) == 1
        assert sorted(pool.map(lambda c: c.increment("n"), caches * 10)) == list(range(1, 61))
    assert caches[0].decrement("n", 2) == 58


def test_subscriber_anchors_and_trim(client):
    seen, late = [], []
    with (
        S3Channel("b", client=client) as writer,
        S3Channel("b", client=client) as reader,
        patch.object(reader._listener, "start"),
    ):
        writer.broadcast("x", "old")
        reader.subscribe("x", seen.append)
        writer.broadcast("x", b"first")
        reader.subscribe("x", late.append)
        writer.broadcast("x", "second")
        assert reader._dispatch_new() == 3
        assert seen == [b"first", b"second"] and late == [b"second"]
        assert reader._dispatch_new() == 0
        reader.unsubscribe("x", seen.append)
        with patch("firm.channel.s3.now_utc", return_value=now_utc() + timedelta(days=2)):
            assert writer.trim() == 3
        writer.broadcast("x", "after")
        assert reader._dispatch_new() == 1 and late[-1] == b"after"


def test_channel_listener_and_concurrent_publish(client):
    ready = Event()
    seen = []

    def receive(data):
        seen.append(data)
        if len(seen) == 20:
            ready.set()

    with S3Channel("b", client=client, polling_interval=0.01) as reader:
        reader.subscribe("x", receive)
        with ThreadPoolExecutor(4) as pool:
            list(
                pool.map(lambda i: S3Channel("b", client=client).broadcast(b"x", str(i)), range(20))
            )
        assert ready.wait(5)
    assert sorted(int(x) for x in seen) == list(range(20))


def test_queue_claim_recovery_and_fencing(client):
    first, second = [S3Queue("b", client=client, lease_seconds=10) for _ in range(2)]
    task = job()(lambda: None)
    ident = first.enqueue(task)
    old = first.claim()
    assert old.id == ident and second.claim() is None
    first.renew(old)
    with patch("firm.queue.s3.now_utc", return_value=now_utc() + timedelta(seconds=11)):
        fresh = second.claim()
        assert fresh.id == ident and fresh.token != old.token
        for action in (first.acknowledge, first.fail, first.renew):
            with pytest.raises(ObjectConflict):
                action(old)
        second.acknowledge(fresh)
    assert first.claim() is None


def test_priority_retry_schedule_and_failures(client):
    ran, errors = [], []

    @job(attempts=2, backoff=0, priority=-1)
    def urgent(arg):
        ran.append(arg)
        raise ValueError("boom")

    @job()
    def ordinary(*, value):
        ran.append(value)

    queue = S3Queue("b", client=client, on_error=errors.append)
    queue.enqueue(ordinary, value=1)
    queue.enqueue_in(timedelta(days=1), ordinary, value=2)
    ident = queue.enqueue(urgent, Decimal("3.4"))
    assert queue.run_once() and queue.run_once() and queue.run_once()
    assert ran == [Decimal("3.4"), Decimal("3.4"), 1]
    assert len(errors) == 2 and queue.failed() == {ident: urgent.class_name}
    assert not queue.run_once()
    assert queue.retry(ident) and not queue.discard(ident)
    assert queue.run_once() and queue.run_once() and queue.discard(ident)
    with patch("firm.queue.s3.now_utc", return_value=now_utc() + timedelta(days=2)):
        assert queue.run_once() and ran[-1] == 2


def test_multiple_workers(client):
    ran = []
    task = job()(ran.append)
    queues = [S3Queue("b", client=client) for _ in range(4)]
    for i in range(20):
        queues[0].enqueue(task, i)
    with ThreadPoolExecutor(4) as pool:
        assert sum(pool.map(lambda q: q.run_once(), queues * 6)) == 20
    assert sorted(ran) == list(range(20))


def test_queue_worker_renewal_and_capacity(client):
    renewed = Event()
    finished = Event()
    queue = S3Queue("b", client=client, lease_seconds=1)

    @job()
    def task():
        if renewed.wait(3):
            finished.set()

    renew = queue.renew

    def track(claim):
        renew(claim)
        renewed.set()

    queue.enqueue(task)
    with patch("firm.queue.s3.MAX_OBJECT_BYTES", 50), pytest.raises(ValueError, match="full"):
        queue.enqueue(task)
    with patch.object(queue, "renew", track):
        worker = queue.worker(polling_interval=0.01)
        worker.start()
        try:
            assert finished.wait(5)
        finally:
            worker.stop()
    assert not queue.run_once()


def test_channel_close_inside_callback(client):
    stopped = Event()
    channel = S3Channel("b", client=client)

    def shutdown(_):
        channel.close()
        stopped.set()

    channel.subscribe("x", shutdown)
    channel.broadcast("x", "bye")
    assert stopped.wait(3)
    with pytest.raises(RuntimeError, match="closed"):
        channel.subscribe("x", shutdown)


def test_overflow_preserves_channel_backlog(client):
    received = []
    with S3Channel("b", client=client) as channel, patch.object(channel._listener, "start"):
        channel.subscribe("x", received.append)
        channel.broadcast("x", b"first")
        with (
            patch("firm._core.s3.objects.MAX_OBJECT_BYTES", 512),
            pytest.raises(ValueError, match="size"),
        ):
            channel.broadcast("x", b"x" * 512)
        assert channel._dispatch_new() == 1
        assert received == [b"first"]


def test_repeated_conflicts_do_not_commit_partial_state(client):
    cache = S3Cache("b", client=client)
    cache.set("key", 41)
    with (
        patch.object(cache.store, "swap", return_value=False),
        patch("firm._core.s3.state.time.sleep"),
        pytest.raises(ObjectConflict, match="busy"),
    ):
        cache.increment("key")
    assert cache.get("key") == 41


def test_incompatible_jobs_are_rejected(client):
    queue = S3Queue("b", client=client)
    with pytest.raises(ValueError, match="different queue"):
        queue.enqueue(job(queue="other")(lambda: None))
    task = job()(lambda: None)
    with (
        patch.object(task, "concurrency", object()),
        pytest.raises(ValueError, match="concurrency"),
    ):
        queue.enqueue(task)
    assert not queue.run_once()
