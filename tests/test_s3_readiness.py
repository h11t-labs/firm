"""Admission, ambiguous outcomes and recovery across primary S3 adapters."""

from concurrent.futures import ThreadPoolExecutor
from functools import partial
from threading import Event
from unittest.mock import patch
from uuid import uuid4

import pytest

from firm._core.s3.objects import UnknownWriteOutcome
from firm.audit import AuditLog, S3Storage, UnknownBatchOutcome, UnknownEventOutcome
from firm.cache import S3Cache
from firm.channel import S3Channel
from firm.queue import S3Queue, job
from tests.audit.conftest import MemoryS3


@pytest.mark.parametrize("kind", ["cache", "counter", "channel", "queue", "audit", "batch"])
def test_saturation_before_io_and_recovery(kind):
    client = MemoryS3()
    opts = {"client": client, "max_publishers": 1}
    if kind in ("audit", "batch"):
        adapter = S3Storage("b", log_id=str(uuid4()), **opts)
        log = AuditLog(storage=adapter)
        event = log.prepare("test")
        send = (lambda: log.write_many([event])) if kind == "batch" else lambda: log.write(event)
    elif kind == "channel":
        adapter = S3Channel("b", **opts)
        send = partial(adapter.broadcast, "topic", b"test")
    elif kind == "queue":
        adapter = S3Queue("b", **opts)
        task = job()(lambda: None)
        send = partial(adapter.enqueue, task)
    else:
        adapter = S3Cache("b", **opts)
        send = (lambda: adapter.set("x", 1)) if kind == "cache" else lambda: adapter.increment("x")

    entered, resume = Event(), Event()

    def outage(**kwargs):
        entered.set()
        assert resume.wait(10)
        raise TimeoutError

    try:
        with (
            patch.object(client, "put_object", side_effect=outage) as put,
            ThreadPoolExecutor(1) as pool,
        ):
            first = pool.submit(send)
            try:
                assert entered.wait(5)
                before = client.request_count
                for _ in range(50):
                    with pytest.raises(BlockingIOError):
                        send()
                assert client.request_count == before and put.call_count == 1
                assert adapter.publisher_status() == {"limit": 1, "active": 1, "rejected": 50}
            finally:
                resume.set()
            expected = {
                "queue": UnknownWriteOutcome,
                "audit": UnknownEventOutcome,
                "batch": UnknownBatchOutcome,
            }.get(kind, TimeoutError)
            with pytest.raises(expected):
                first.result()
        assert adapter.publisher_status()["active"] == 0
        send()
        if kind == "batch":
            send()  # individual fallback must reuse the batch slot
            assert log.count() == 1
            assert adapter.batch_status()["fallback"] == 1
        assert adapter.publisher_status() == {"limit": 1, "active": 0, "rejected": 50}
    finally:
        adapter.close()


def test_lost_responses_are_reconciled_without_blind_replay():
    client = MemoryS3()
    log_id = str(uuid4())
    with S3Cache("b", client=client) as cache, S3Channel("b", client=client) as channel:
        client.fail_after_put = True
        with pytest.raises(TimeoutError):
            cache.increment("n")
        client.fail_after_put = True
        with pytest.raises(TimeoutError):
            channel.broadcast("topic", b"one")
    with S3Cache("b", client=client) as cache, S3Channel("b", client=client) as channel:
        assert cache.get("n") == 1
        assert channel.summary()["messages"] == 1
    original = client.put_object

    def lose_commit(**kwargs):
        result = original(**kwargs)
        if "/queues/v2/" in kwargs["Key"] or "/batches/" in kwargs["Key"]:
            raise TimeoutError
        return result

    with patch.object(client, "put_object", lose_commit):
        with S3Queue("b", client=client) as queue, pytest.raises(TimeoutError):
            queue.enqueue(job()(lambda: None))
        with AuditLog(storage=S3Storage("b", client=client, log_id=log_id)) as log:
            event = log.prepare("test")
            with pytest.raises(UnknownEventOutcome):
                log.write(event)
    with S3Queue("b", client=client) as queue:
        assert queue.size() == queue.drain() == 1
    with AuditLog(storage=S3Storage("b", client=client, log_id=log_id)) as log:
        assert log.count() == 1
        assert log.storage.read_row(1)["entry_id"] == event.entry_id
        log.write(event)
        assert log.count() == 1


def test_auto_trim_reaches_late_and_first_sealed_pages():
    from datetime import timedelta

    from firm._core.clock import now_utc
    from firm._core.s3.state import PAGE_SIZE, encode

    with S3Channel("b", client=MemoryS3(), message_retention=30) as channel:
        key = channel._topic("t")
        old = (now_utc() - timedelta(hours=1)).isoformat()
        for page in range(131):
            end = (page + 1) * PAGE_SIZE
            channel.store.put(
                channel._page(key, page),
                encode({"revision": "seed", "sequence": end, "messages": [[end, old, "YQ=="]]}),
            )
        with patch("firm.channel.s3.secrets.randbelow", side_effect=[129, 0]) as choose:
            channel.broadcast("t", b"a")
            channel.broadcast("t", b"b")
        choose.assert_called_with(131)
        for page in (129, 0):
            assert channel._read(channel._page(key, page))[0]["retired"]
        assert channel.trim("t") == 129


def test_sigterm_stops_s3_worker_and_restores_handler():
    import signal

    from click.testing import CliRunner

    from firm.queue.cli import main

    previous = signal.getsignal(signal.SIGTERM)
    client = MemoryS3()

    def terminate(_):
        handler = signal.getsignal(signal.SIGTERM)
        assert callable(handler)
        handler(signal.SIGTERM, None)

    with (
        patch("boto3.client", return_value=client),
        patch.object(client, "close", create=True),
        patch("firm.queue.cli.S3Worker") as worker,
        patch("time.sleep", side_effect=terminate),
    ):
        result = CliRunner().invoke(main, ["s3", "--bucket", "b", "work", "--import", __name__])
    assert result.exit_code == 0, result.exception
    worker.return_value.request_stop.assert_called_once()
    worker.return_value.stop.assert_called_once_with(timeout=None)
    assert signal.getsignal(signal.SIGTERM) == previous


def test_conditional_cache_hit_revalidates_eviction_and_delete():
    client = MemoryS3()
    reader = S3Cache("b", client=client, local_cache_bytes=300)
    writer = S3Cache("b", client=client)
    writer.set("x", [1])
    reader.get("x").append(9)
    with patch.object(client, "get_object", wraps=client.get_object) as get:
        assert reader.get("x") == [1]
        assert "IfNoneMatch" in get.call_args.kwargs
    writer.set("x", [2])
    assert reader.get("x") == [2]
    writer.delete("x")
    assert reader.get("x") is None
    for i in range(10):
        writer.set(str(i), i)
        assert reader.get(str(i)) == i
    assert 0 < reader._local_size <= 300 and len(reader._local) < 10


def test_quiet_channel_uses_one_get_per_topic():
    client = MemoryS3()
    with S3Channel("b", client=client) as channel, patch.object(channel._listener, "start"):
        for i in range(10):
            channel.subscribe(str(i), lambda _: None)
        before = client.request_count
        assert channel._dispatch_new() == 0
        assert client.request_count - before == 10


def test_quiet_channel_revalidates_tail_without_downloading_payload() -> None:
    client = MemoryS3()
    seen = []
    with (
        S3Channel("b", client=client, auto_trim=False) as bus,
        patch.object(bus._listener, "start"),
    ):
        bus.subscribe("room", seen.append)
        bus.broadcast("room", b"first")
        assert bus._dispatch_new() == 1
        with patch.object(client, "get_object", wraps=client.get_object) as get:
            assert bus._dispatch_new() == 0
            assert get.call_count == 1 and get.call_args.kwargs["IfNoneMatch"]
        bus.broadcast("room", b"second")
        assert bus._dispatch_new() == 1
        assert seen == [b"first", b"second"]
        bus.unsubscribe("room", seen.append)
        assert not bus._tails
