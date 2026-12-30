"""Offline request budgets using production APIs. Set FIRM_S3_SCALE=1 for millions."""

from __future__ import annotations

import io
import json
import os
from bisect import bisect_right, insort
from collections import Counter
from contextlib import contextmanager
from datetime import timedelta
from time import perf_counter
from unittest.mock import patch

from firm._core.clock import now_utc
from firm.cache import S3Cache
from firm.channel import S3Channel
from firm.queue import S3Queue, job
from firm.ui import build_dashboard
from firm.ui.app import DashboardApp, UIRequest
from tests.audit.conftest import S3Error

N = 1_000_000 if os.getenv("FIRM_S3_SCALE") == "1" else 513


class Meter:
    """Single-bucket, single-thread, current-version double with indexed LIST."""

    def __init__(self):
        self.data = {}
        self.index = {}
        self.serial = 0
        self.count = Counter()

    def get_object(self, *, Key, **kwargs):
        self.count["GET"] += 1
        if Key not in self.data:
            raise S3Error("NoSuchKey")
        body, tag = self.data[Key]
        self.count["read_bytes"] += len(body)
        return {"ETag": tag, "Body": io.BytesIO(body)}

    def put_object(self, *, Key, Body, IfMatch=None, IfNoneMatch=None, **kwargs):
        self.count["PUT"] += 1
        old = self.data.get(Key)
        if (IfMatch and (not old or IfMatch != old[1])) or (IfNoneMatch and old):
            raise S3Error("PreconditionFailed")
        if not old:
            for prefix, keys in self.index.items():
                if Key.startswith(prefix):
                    insort(keys, Key)
        self.serial += 1
        tag = f'"{self.serial}"'
        self.data[Key] = (Body, tag)
        self.count["written_bytes"] += len(Body)
        return {"ETag": tag}

    def list_objects_v2(self, *, Prefix, StartAfter, MaxKeys, **kwargs):
        self.count["LIST"] += 1
        if Prefix not in self.index:
            self.index[Prefix] = sorted(key for key in self.data if key.startswith(Prefix))
        keys = self.index[Prefix]
        start = bisect_right(keys, StartAfter)
        stop = start + MaxKeys
        return {
            "Contents": [
                {"Key": k, "ETag": self.data[k][1], "Size": len(self.data[k][0])}
                for k in keys[start:stop]
            ],
            "IsTruncated": stop < len(keys),
        }

    def delete_object(self, *, Key, IfMatch, **kwargs):
        self.count["DELETE"] += 1
        if self.data[Key][1] != IfMatch:
            raise S3Error("PreconditionFailed")
        del self.data[Key]
        # Keep the ordered cursor stable while an expiry sweep is paging.
        return {}

    def delete_objects(self, *, Delete, **kwargs):
        self.count["DELETE"] += 1
        for item in Delete["Objects"]:
            self.data.pop(item["Key"], None)
        self.index.clear()
        return {}

    @contextmanager
    def measure(self, label):
        self.count.clear()
        start = perf_counter()
        yield
        print(
            json.dumps(
                {"phase": label, "n": N, "seconds": round(perf_counter() - start, 6), **self.count}
            ),
            flush=True,
        )


def latency(label, operation):
    samples = []
    for _ in range(100):
        start = perf_counter()
        operation()
        samples.append((perf_counter() - start) * 1000)
    samples.sort()
    print(
        json.dumps(
            {
                "phase": label,
                "samples": 100,
                "p50_ms": samples[49],
                "p95_ms": samples[94],
                "p99_ms": samples[98],
            }
        ),
        flush=True,
    )


def dashboard(**sources):
    app = DashboardApp(build_dashboard(**sources))
    part = next(iter(sources)).split("_")[0]
    if part == "channel":
        part = "channels"
    response = app.handle(UIRequest("GET", "/s3/" + part))
    assert response.status == 200
    return response.body


def test_cache_workload():
    client = Meter()
    cache = S3Cache("b", client=client)
    with client.measure("cache_write"):
        for i in range(N):
            cache.set(str(i), i)
        assert client.count["PUT"] == N
    cold = S3Cache("b", client=client)
    with client.measure("cache_lookup"):
        for i in range(0, N, max(1, N // 1000)):
            assert cold.get(str(i)) == i
        assert client.count["GET"] <= 1024
    with client.measure("cache_dashboard"):
        assert b"Next page" in dashboard(cache_s3=cold)
        assert client.count["GET"] == 25 and client.count["LIST"] == 1

    latency("cache_dashboard_latency", lambda: dashboard(cache_s3=cold))
    expired = now_utc() + timedelta(days=15)
    with (
        patch("firm.cache.s3.now_utc", lambda: expired),
        client.measure("cache_expire"),
    ):
        assert cold.expire() == N
        # The only retained metadata is a bounded set of deletion revisions.
        assert 0 < len(client.data) <= 256
        for key, (body, _) in client.data.items():
            assert key.startswith(cold.store.prefix + "cache-deletes/v1/")
            assert set(json.loads(body)) == {"revision"}
        assert client.count["DELETE"] == N and client.count["LIST"] == (N + 999) // 1000


def test_queue_workload():
    client = Meter()
    q = S3Queue("b", client=client)
    work = job()(lambda i: i)
    with client.measure("queue_publish"):
        for start in range(0, N, 128):
            ids = q.enqueue_many([(work, (i,), {}) for i in range(start, min(N, start + 128))])
            assert ids[0] == start + 1
        assert ids[-1] == N
    cold = S3Queue("b", client=client)
    pages = (N + 127) // 128
    with client.measure("queue_dashboard"):
        assert b"Next page" in dashboard(queue_s3=cold)
        assert client.count["GET"] <= 4 and client.count["LIST"] <= 2
    with client.measure("queue_cold_claim"):
        first = cold.claim()
        assert first.id == 1 and client.count["GET"] == pages + 4
    with client.measure("queue_warm_claim"):
        second = cold.claim()
        assert second.id == 2 and client.count["GET"] == 4
        assert client.count["LIST"] == (pages - 2) // 1000 + 1
    expected = iter(range(3, 103))

    def take_next():
        assert cold.claim().id == next(expected)

    with client.measure("queue_sample"):
        latency("queue_claim_latency", take_next)
        assert client.count["GET"] == 400
        assert client.count["LIST"] == 100 * ((pages - 2) // 1000 + 1)
    with client.measure("queue_renew_ack"):
        cold.renew(first)
        cold.acknowledge(first)
        cold.acknowledge(second)
        assert client.count["DELETE"] == 2 and client.count["PUT"] == 3
    with client.measure("queue_build_index"):
        assert q.refresh_claim_index() == pages - 1
    with client.measure("queue_indexed_cold_claim"):
        assert S3Queue("b", client=client).claim().id == 103
        assert client.count["GET"] == 5
    with client.measure("queue_sweep"):
        assert cold.sweep_arguments() == 0 and client.count["GET"] == pages


def test_channel_workload():
    client = Meter()
    received = 0

    def receive(payload):
        nonlocal received
        assert payload == str(received).encode()
        received += 1

    with (
        S3Channel("b", client=client, auto_trim=False) as reader,
        patch.object(reader._listener, "start"),
    ):
        reader.subscribe("events", receive)
        writer = S3Channel("b", client=client, auto_trim=False)
        with client.measure("channel_publish"):
            for i in range(N):
                writer.broadcast("events", str(i))
            assert client.count["PUT"] == N
        pages = (N + 127) // 128
        with client.measure("channel_dashboard"):
            assert b"Latest Page Messages" in dashboard(channel_s3=writer)
            assert client.count["GET"] == 1 and client.count["LIST"] == 2
        with client.measure("channel_catchup"):
            while received < N:
                assert reader._dispatch_new() > 0
            assert received == N
            assert client.count["GET"] == pages

        def poll_idle():
            assert reader._dispatch_new() == 0

        latency("channel_idle_latency", poll_idle)
        with client.measure("channel_idle"):
            assert reader._dispatch_new() == 0
            assert client.count["GET"] <= 1 and not client.count["LIST"]
        with (
            patch("firm.channel.s3.now_utc", return_value=now_utc() + timedelta(days=2)),
            client.measure("channel_trim"),
        ):
            assert writer.trim() == N
            assert client.count["PUT"] == pages


def test_claim_index_rechecks_changed_and_scheduled_pages():
    client = Meter()
    q = S3Queue("b", client=client)
    work = job(priority=10)(lambda i: i)
    urgent = job(priority=1)(lambda i: i)
    for _ in range(4):
        q.enqueue_many([(work, (i,), {}) for i in range(128)])
    due = now_utc() + timedelta(days=1)
    q.enqueue(work, 0)
    assert q.refresh_claim_index() == 4
    reader = S3Queue("b", client=client)
    assert reader.claim().id == 1
    immediate = q.enqueue(urgent, 1)
    claimed = reader.claim()
    assert claimed.id == immediate
    reader.acknowledge(claimed)
    scheduled = q.enqueue_at(due, urgent, 0)
    q.refresh_claim_index()
    reader = S3Queue("b", client=client)
    with patch("firm.queue.s3.now_utc", return_value=due):
        assert reader.claim().id == scheduled


def test_claim_shard_preserves_priority_and_steals():
    import pytest

    client = Meter()
    queue = S3Queue("b", client=client)
    work = job(priority=10)(lambda i: i)
    urgent = job(priority=1)(lambda i: i)
    for _ in range(4):
        queue.enqueue_many([(work, (i,), {}) for i in range(128)])
    top = queue.enqueue(urgent, 0)
    queue.refresh_claim_index()
    with pytest.raises(ValueError):
        queue.worker(shard=2, shards=2)
    assert queue.claim(shard=1, shards=2).id == top
    assert queue.claim(shard=1, shards=2).id == 129
    assert queue.claim(shard=0, shards=2).id == 1
    assert queue.claim(shard=7, shards=8).id == 2
    assert queue.claim().id == 3
    worker = queue.worker(shard=1, shards=2)
    worker._heartbeat.register()
    assert next(iter(queue.workers().values()))["affinity"] == "1/2"
    worker._heartbeat.on_stop()
    assert not queue.workers()


def test_queue_index_refresh_only_reads_changed_pages() -> None:
    client = Meter()
    queue = S3Queue("b", client=client)
    work = job()(lambda i: i)
    for start in range(0, 513, 128):
        queue.enqueue_many([(work, (i,), {}) for i in range(start, min(start + 128, 513))])
    assert queue.refresh_claim_index() == 4
    with client.measure("queue_index_unchanged"):
        assert S3Queue("b", client=client).refresh_claim_index() == 4
        assert client.count["GET"] == 1 and client.count["PUT"] == 0
    queue.enqueue(work, 513)
    with client.measure("queue_index_one_change"):
        assert S3Queue("b", client=client).refresh_claim_index() == 4
        assert client.count["GET"] == 2 and client.count["PUT"] == 1


def test_expiry_scan_reuses_only_current_metadata() -> None:
    client = Meter()
    cache = S3Cache("b", client=client)
    cache.set_multi({"a": 1, "b": 2})
    assert cache.summary()["entries"] == 2
    with client.measure("expiry_unchanged"):
        assert cache.expiry.run_once() == 0
        assert client.count["GET"] == 0 and client.count["LIST"] == 1
    S3Cache("b", client=client).set("b", 3)
    with client.measure("expiry_changed"):
        assert cache.summary()["entries"] == 2
        assert client.count["GET"] == 1
    with patch("firm.cache.s3.now_utc", return_value=now_utc() + timedelta(days=15)):
        assert cache.expiry.run_once() == 2


def test_channel_batch_single_publication() -> None:
    client = Meter()
    bus = S3Channel("b", client=client)
    with client.measure("channel_batch"):
        bus.broadcast_many("topic", ["test"] * 128)
        assert client.count["PUT"] == 1
    assert bus.summary()["messages"] == 128


def test_blocked_poll_reads_group_once_without_writes():
    client = Meter()
    queue = S3Queue("b", client=client)
    task = job(concurrency={"to": 1})(lambda: None)
    ids = queue.enqueue_many([(task, (), {})] * 61)
    held = queue.claim()
    client.count.clear()
    assert queue.claim() is None
    assert client.count["PUT"] == 0
    assert client.count["GET"] <= 4
    queue.acknowledge(held)
    assert queue.claim().id == ids[1]


def test_due_retries_share_free_capacity():
    queue = S3Queue("b", client=Meter())
    task = job(concurrency={"to": 1})(lambda: None)
    ids = []
    for _ in range(3):
        ids.append(queue.enqueue(task))
        queue.fail(queue.claim(), retry_after=60)
    later = now_utc() + timedelta(seconds=61)
    with (
        patch("firm.queue.s3.now_utc", return_value=later),
        patch("firm.queue.s3_groups.now_utc", return_value=later),
    ):
        assert queue.size() == 1
        assert queue.summary()["blocked"] == 2
        assert queue.job_detail(ids[1])["state"] == "blocked"
        assert queue.clear() == 1
        assert queue.claim().id == ids[1]


def test_channel_time_bounds_use_utc_instants():
    channel = S3Channel("b", client=Meter())
    stamp = now_utc().replace(microsecond=123456)
    with patch("firm.channel.s3.now_utc", return_value=stamp):
        channel.broadcast("topic", "value")
    topic = channel.inspect_page()["rows"][0]["topic"]
    start = stamp.isoformat(timespec="seconds") + "Z"
    assert channel.message_page(topic, since=start)["rows"]
    assert not channel.message_page(topic, until=start)["rows"]
    offset = (stamp + timedelta(hours=1)).isoformat() + "+01:00"
    assert channel.message_page(topic, since=offset)["rows"]
    assert not channel.message_page(topic, until=offset)["rows"]


def test_claim_checks_only_competitive_groups():
    client = Meter()
    queue = S3Queue("b", client=client)
    task = job(concurrency={"to": 1, "key": lambda i: i})(lambda i: None)
    for start in range(0, 1024, 128):
        queue.enqueue_many([(task, (i,), {}) for i in range(start, start + 128)])
    client.count.clear()
    assert queue.claim().id == 1
    assert client.count["GET"] <= 14
    assert queue.claim(shard=1, shards=2).id == 129


def test_clear_reuses_due_ranks_across_pages():
    client = Meter()
    queue = S3Queue("b", client=client)
    task = job(concurrency={"to": 1, "key": lambda i: i})(lambda i: None)
    due = now_utc() + timedelta(hours=1)
    for start in range(0, 1024, 128):
        queue._publish([(task, (i,), {}) for i in range(start, start + 128)], due)
    with patch("firm.queue.s3.now_utc", return_value=due):
        client.count.clear()
        assert queue.job_detail(1)["state"] == "ready"
        assert client.count["GET"] <= 10
        client.count.clear()
        assert queue.clear() == 1024
        assert client.count["LIST"] == 2
        assert client.count["GET"] <= 2 * 1024 + 3 * 8


def test_expired_groups_share_publication_scan_only_within_one_view():
    client = Meter()
    queue = S3Queue("b", client=client)
    task = job(concurrency={"duration": 2, "key": lambda i: i})(lambda i: None)
    for start in (0, 128):
        queue.enqueue_many([(task, (i,), {}) for i in range(start, start + 128)])
    later = now_utc() + timedelta(seconds=30)
    with patch("firm.queue.s3.now_utc", return_value=later):
        for _ in range(2):
            client.count.clear()
            assert queue.size() == 256
            assert client.count["LIST"] == 2
            assert client.count["GET"] == 260
