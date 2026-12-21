"""Cross-process checks against disposable provider prefixes in the backend matrix."""

import subprocess
import sys
import time
from threading import Event
from uuid import uuid4

import pytest

from firm.audit import AuditLog, S3Storage
from firm.cache import S3Cache
from firm.channel import S3Channel
from firm.queue import S3Queue

# Exit inside a successful audit publication, before the caller can see the receipt.
# Leave another job leased, with no opportunity for graceful shutdown.
_CRASH = """
import os, sys
from firm.audit import AuditLog, S3Storage, PreparedEvent
from firm.cache import S3Cache
from firm.channel import S3Channel
from firm.queue import S3Queue, job

bucket, prefix, log_id, endpoint, region = sys.argv[1:]
opts = dict(bucket=bucket, prefix=prefix, endpoint_url=endpoint, region=region)
log = AuditLog(storage=S3Storage(**opts, log_id=log_id))
cache = S3Cache(**opts)
channel = S3Channel(**opts)
queue = S3Queue(**opts, lease_seconds=2)
cache.increment("committed")
channel.broadcast("news", b"before")
queue.enqueue(job()(lambda: None))
claim = queue.claim()
assert claim and claim.id == 1
original = log.storage.store.client.put_object
def exit_after_commit(**kwargs):
    result = original(**kwargs)
    if "/batches/" in kwargs["Key"]:
        os._exit(73)
    return result
log.storage.store.client.put_object = exit_after_commit
log.write(PreparedEvent(sys.stdin.read()))
raise AssertionError("did not intercept publication")
"""


@pytest.mark.backend_contract
def test_live_s3_process_death(live_s3):
    primary, bucket, prefix = live_s3
    endpoint, region = primary.meta.endpoint_url, primary.meta.region_name
    options = {"bucket": bucket, "prefix": prefix, "region": region, "endpoint_url": endpoint}
    log_id = str(uuid4())
    messages = []
    received = Event()

    def listen(data):
        messages.append(data)
        if data == b"after":
            received.set()

    with S3Channel(**options, polling_interval=0.1) as listener:
        listener.subscribe("news", listen)
        with AuditLog(storage=S3Storage(**options, log_id=log_id)) as writer:
            event = writer.prepare("committed")
        child = subprocess.run(  # noqa: S603 - fixed Python program, no shell
            [sys.executable, "-c", _CRASH, bucket, prefix, log_id, endpoint, region],
            input=event.body,
            text=True,
            timeout=60,
            check=False,
        )
        assert child.returncode == 73
        with AuditLog(storage=S3Storage(**options, log_id=log_id)) as reader:
            reader.write(event)
            assert reader.count() == 1
            assert reader.get(1)["action"] == "committed"
        with S3Cache(**options) as cache, S3Channel(**options) as replacement:
            assert cache.get("committed") == 1
            replacement.broadcast("news", b"after")
            assert received.wait(10)
            assert messages == [b"before", b"after"]
        with S3Queue(**options) as queue:
            deadline = time.monotonic() + 15
            while (claim := queue.claim()) is None:
                assert time.monotonic() < deadline
                time.sleep(0.1)
            assert claim.id == 1
            queue.acknowledge(claim)
            assert queue.claim() is None


def _cycle(options, rounds):
    """Four independent producers. Reopen readers and verify every checkpoint."""
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import ExitStack

    from firm.queue import job

    seen = []
    messages = []
    log_id = str(uuid4())
    done = Event()

    @job()
    def consume(value):
        seen.append(value)

    def receive(value):
        messages.append(value.decode())
        if len(messages) == 4 * rounds:
            done.set()

    def produce(index):
        with ExitStack() as stack:
            cache = stack.enter_context(S3Cache(**options))
            channel = stack.enter_context(S3Channel(**options))
            queue = stack.enter_context(S3Queue(**options))
            log = stack.enter_context(AuditLog(storage=S3Storage(**options, log_id=log_id)))
            for seq in range(rounds):
                label = f"{index}-{seq}"
                cache.increment("n")
                queue.enqueue(consume, label)
                channel.broadcast("writes", label)
                log.write(log.prepare(label))

    with S3Channel(**options, polling_interval=0.1) as listener:
        listener.subscribe("writes", receive)
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(produce, range(4)))
        assert done.wait(15)

    expected = [f"{i}-{j}" for i in range(4) for j in range(rounds)]
    with (
        S3Cache(**options) as cache,
        S3Queue(**options) as queue,
        AuditLog(storage=S3Storage(**options, log_id=log_id)) as reader,
    ):
        assert cache.get("n") == len(expected)
        assert queue.drain(limit=len(expected) + 1) == len(expected)
        assert sorted(seen) == sorted(expected)
        assert reader.count() == len(expected)
        assert sorted(row["action"] for row in reader.search(limit=len(expected))) == sorted(
            expected
        )
        assert sorted(messages) == sorted(expected)
        for i in range(4):
            assert [v for v in messages if v.startswith(f"{i}-")] == [
                f"{i}-{j}" for j in range(rounds)
            ]


def test_memory_replica_cycle():
    from tests.audit.conftest import MemoryS3

    _cycle({"bucket": "test", "client": MemoryS3(), "prefix": "cycle"}, 4)


@pytest.mark.backend_contract
def test_live_s3_replica_cycles(live_s3):
    import os

    primary, bucket, prefix = live_s3
    seconds = int(os.getenv("FIRM_S3_SOAK_SECONDS", "0"))
    assert seconds >= 0
    start = time.monotonic()
    cycles = 0
    while True:
        _cycle(
            {
                "bucket": bucket,
                "prefix": f"{prefix}/{cycles}",
                "region": primary.meta.region_name,
                "endpoint_url": primary.meta.endpoint_url,
            },
            12 if seconds else 3,
        )
        cycles += 1
        elapsed = time.monotonic() - start
        if elapsed >= seconds:
            print(f"{cycles} replica cycles verified in {elapsed:.1f}s")
            return
        time.sleep(min(5, seconds - elapsed))
