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
            assert reader.count() == 1
            original = reader.get(1)
            assert reader.storage.read_row(1)["entry_id"] == event.entry_id
            reader.write(event)
            assert reader.get(1) == original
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


def _cycle(options, rounds, log_id, offset):
    """Four independent producers. Reopen readers and verify every checkpoint."""
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import ExitStack

    from firm.queue import job

    sequences = range(offset, offset + rounds)
    seen = []
    messages = []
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
            for seq in sequences:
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

    expected = [f"{i}-{j}" for i in range(4) for j in sequences]
    with (
        S3Cache(**options) as cache,
        S3Queue(**options) as queue,
        AuditLog(storage=S3Storage(**options, log_id=log_id)) as reader,
    ):
        assert cache.get("n") == 4 * (offset + rounds)
        assert queue.drain(limit=len(expected) + 1) == len(expected)
        assert sorted(seen) == sorted(expected)
        assert reader.count() == 4 * (offset + rounds)
        assert sorted(row["action"] for row in reader.history(limit=len(expected))) == sorted(
            expected
        )
        assert sorted(messages) == sorted(expected)
        for i in range(4):
            assert [v for v in messages if v.startswith(f"{i}-")] == [f"{i}-{j}" for j in sequences]


def _reconcile(options, log_id, total):
    """Stream all physical pages after restart with one counter per producer."""
    expected = [0] * 4
    with AuditLog(storage=S3Storage(**options, log_id=log_id)) as reader:
        assert reader.count() == 4 * total
        for refs in reader.storage.journal.above(0):
            for row in reader.storage.iter_events(refs):
                sender, seq = map(int, row["action"].split("-"))
                assert 0 <= sender < 4 and seq == expected[sender]
                expected[sender] += 1
        assert expected == [total] * 4


def test_memory_replica_cycle():
    from tests.audit.conftest import MemoryS3

    options = {"bucket": "test", "client": MemoryS3(), "prefix": "cycle"}
    log_id = str(uuid4())
    for i in range(3):
        _cycle(options, 23, log_id, i * 23)
    _reconcile(options, log_id, 69)


@pytest.mark.backend_contract
def test_live_s3_replica_cycles(live_s3):
    import os

    primary, bucket, prefix = live_s3
    seconds = int(os.getenv("FIRM_S3_SOAK_SECONDS", "0"))
    assert seconds >= 0
    start = time.monotonic()
    cycles = 0
    rounds = 12 if seconds else 3
    log_id = str(uuid4())
    options = {
        "bucket": bucket,
        "prefix": prefix,
        "region": primary.meta.region_name,
        "endpoint_url": primary.meta.endpoint_url,
    }
    while True:
        _cycle(options, rounds, log_id, cycles * rounds)
        cycles += 1
        elapsed = time.monotonic() - start
        if cycles % 10 == 0:
            print(
                f"{cycles} restarts, {cycles * rounds * 4} writes per backend in {elapsed:.1f}s",
                flush=True,
            )
        if elapsed >= seconds:
            _reconcile(options, log_id, cycles * rounds)
            print(f"{cycles} cycles in {elapsed:.1f}s, reconciled {4 * cycles * rounds} events")
            return
        time.sleep(min(5, seconds - elapsed))


def _pressure(options, bursts):
    """Offer eight concurrent operations per slot and reconcile acknowledged work."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from firm.queue import job

    seen = []

    @job()
    def process(value):
        seen.append(value)

    with (
        S3Cache(**options, max_publishers=1) as cache,
        S3Queue(**options, max_publishers=1) as queue,
        S3Channel(**options, max_publishers=1) as channel,
        AuditLog(storage=S3Storage(**options, log_id=str(uuid4()), max_publishers=1)) as log,
        ThreadPoolExecutor(8) as pool,
    ):

        def exercise(adapter, send):
            gate = Barrier(8, timeout=30)

            def submit(value):
                gate.wait()
                try:
                    send(value)
                except BlockingIOError:
                    return None
                return value

            accepted = []
            for n in range(bursts):
                accepted.extend(
                    v for v in pool.map(submit, range(n * 8, n * 8 + 8)) if v is not None
                )
            status = adapter.publisher_status()
            assert status["active"] == 0
            assert len(accepted) + status["rejected"] == bursts * 8
            assert len(accepted) >= bursts
            if "endpoint_url" in options:
                assert status["rejected"] > 0, "live workload did not reach saturation"
            print(
                type(adapter).__name__, len(accepted), "committed,", status["rejected"], "rejected"
            )
            return accepted

        counters = exercise(cache, lambda _: cache.increment("n"))
        assert cache.get("n") == len(counters)
        jobs = exercise(queue, lambda value: queue.enqueue(process, value))
        assert queue.drain(len(jobs) + 1) == len(jobs)
        assert sorted(seen) == jobs
        delivered = []
        channel.subscribe("writes", lambda payload: delivered.append(int(payload)))
        messages = exercise(channel, lambda value: channel.broadcast("writes", str(value)))
        assert channel.summary()["messages"] == len(messages)
        deadline = time.monotonic() + 10
        while len(delivered) < len(messages) and time.monotonic() < deadline:
            time.sleep(0.01)
        assert sorted(delivered) == messages
        events = exercise(log.storage, lambda value: log.record(str(value)))
        assert log.count() == len(events)
        assert sorted(int(row["action"]) for row in log.history(limit=len(events))) == events


def test_memory_pressure():
    from tests.audit.conftest import MemoryS3

    _pressure({"bucket": "test", "client": MemoryS3(), "prefix": "pressure"}, 3)


@pytest.mark.backend_contract
def test_live_s3_pressure(live_s3):
    import os

    primary, bucket, prefix = live_s3
    seconds = int(os.getenv("FIRM_S3_OVERLOAD_SECONDS", "0"))
    assert seconds >= 0
    start = time.monotonic()
    cycles = 0
    while True:
        _pressure(
            {
                "bucket": bucket,
                "prefix": f"{prefix}/{cycles}",
                "region": primary.meta.region_name,
                "endpoint_url": primary.meta.endpoint_url,
            },
            10,
        )
        cycles += 1
        elapsed = time.monotonic() - start
        if elapsed >= seconds:
            print(f"{cycles * 80} attempts per backend verified in {elapsed:.1f}s")
            return


def _shard_race(options):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from firm.queue import job

    task = job()(lambda i: i)
    with S3Queue(**options) as producer:
        for i in range(2):
            producer.enqueue_many([(task, (i,), {}) for _ in range(128)])
        producer.refresh_claim_index()
    gate = Barrier(2, timeout=30)

    def take(shard):
        with S3Queue(**options) as worker:
            gate.wait()
            ids = []
            for _ in range(4):
                claim = worker.claim(shard=shard, shards=2)
                ids.append(claim.id)
                worker.acknowledge(claim)
            return ids

    with ThreadPoolExecutor(2) as pool:
        assert list(pool.map(take, range(2))) == [[1, 2, 3, 4], [129, 130, 131, 132]]
    with S3Queue(**options) as replacement:
        assert replacement.claim(shard=3, shards=4).id == 5


def test_memory_shard_race():
    from tests.audit.conftest import MemoryS3

    _shard_race({"bucket": "test", "client": MemoryS3(), "prefix": "race"})


@pytest.mark.backend_contract
def test_live_s3_shard_race(live_s3):
    primary, bucket, prefix = live_s3
    _shard_race(
        {
            "bucket": bucket,
            "prefix": prefix,
            "region": primary.meta.region_name,
            "endpoint_url": primary.meta.endpoint_url,
        }
    )
