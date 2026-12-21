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
        log.write(event)
        assert log.count() == 1
