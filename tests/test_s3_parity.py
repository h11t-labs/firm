"""Cross-client races, interrupted batches and opt-in S3 diagnostic views."""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import Any
from unittest.mock import patch

import pytest

from firm._core.clock import now_utc
from firm._core.s3.objects import ObjectConflict
from firm.cache import S3Cache
from firm.queue import S3Queue, S3Worker, job
from firm.queue.cli import _selected
from firm.ui import build_dashboard
from firm.ui.app import DashboardApp, UIRequest
from tests.audit.conftest import MemoryS3


@pytest.mark.parametrize("delete", [False, True])
def test_interrupted_batch_is_invisible_to_readers(delete: bool) -> None:
    client = MemoryS3()
    writer = S3Cache("b", client=client)
    reader = S3Cache("b", client=client, local_cache_bytes=8192)
    old = {"a": 1, "b": 2}
    writer.set_multi(old)
    original = client.put_object
    staged = 0

    def interrupt(**kwargs: Any) -> Any:
        nonlocal staged
        if "transaction" in json.loads(kwargs["Body"]):
            staged += 1
            if staged == 2:
                assert reader.get_multi(old) == old
                raise TimeoutError("interrupted")
        return original(**kwargs)

    with patch.object(client, "put_object", interrupt), pytest.raises(TimeoutError):
        if delete:
            writer.delete_multi(old)
        else:
            writer.set_multi({"a": 3, "b": 4})
    assert reader.get_multi(old) == old
    assert reader.summary()["entries"] == 2


def test_concurrent_writer_fences_batch() -> None:
    client = MemoryS3()
    a, b = S3Cache("b", client=client), S3Cache("b", client=client)
    a.set_multi({"a": 1, "b": 2})
    first = min("ab", key=a._key)
    original = a.store.swap

    def race(key: str, data: bytes, *, etag: str | None) -> bool:
        result = original(key, data, etag=etag)
        if key == a._key(first) and "transaction" in json.loads(data):
            b.set(first, 99)
        return result

    with patch.object(a.store, "swap", race), pytest.raises(ObjectConflict):
        a.set_multi({"a": 3, "b": 4})
    assert b.get_multi(["a", "b"]) == {"a": 1, "b": 2, first: 99}


def test_commit_response_lost_and_compaction_interrupted() -> None:
    client = MemoryS3()
    errors = []
    a = S3Cache("b", client=client, on_error=errors.append)
    original = client.put_object

    def fault(**kwargs: Any) -> Any:
        doc = json.loads(kwargs["Body"])
        if doc.get("state") == "commit":
            original(**kwargs)
            raise TimeoutError("lost commit response")
        if "value" in doc:
            raise TimeoutError("compaction blocked")
        return original(**kwargs)

    with patch.object(client, "put_object", fault):
        a.set_multi({"a": 1, "b": 2})
    assert len(errors) == 1
    reader = S3Cache("b", client=client)
    assert reader.get_multi(["a", "b"]) == {"a": 1, "b": 2}
    assert reader.increment("a") == 2 and reader.delete("b")


def test_cache_names_opt_in_and_filtered_pagination() -> None:
    client = MemoryS3()
    cache = S3Cache("b", client=client, searchable_keys=True)
    cache.set_multi({"user:123:a": 1, "user:123:b": 2, "other": 3})
    page = cache.inspect_page(pattern="user:123:*", limit=1)
    rest = cache.inspect_page(page["next"], pattern="user:123:*", limit=1)
    assert {row["name"] for row in page["rows"] + rest["rows"]} == {"user:123:a", "user:123:b"}
    hidden = S3Cache("b", client=client)
    assert "user:123" not in repr(hidden.inspect_page())
    with pytest.raises(ValueError):
        hidden.inspect_page(pattern="*")
    app = DashboardApp(build_dashboard(cache_s3=cache))
    body = app.handle(UIRequest("GET", "/s3/cache", query="pattern=user%3A123%3A%2A")).body
    assert b"user:123:a" in body and b"user:123:b" in body and b">other<" not in body


def test_queue_details_explicit_only() -> None:
    client = MemoryS3()
    q = S3Queue("b", client=client, diagnostics=True)
    q.enqueue(job()(lambda x: x), "<secret>")
    q.fail(q.claim(), error=ValueError("private-error"))
    hidden = S3Queue("b", client=client)
    for queue in [hidden, q]:
        app = DashboardApp(build_dashboard(queue_s3=queue))
        assert b"private-error" not in app.handle(UIRequest("GET", "/s3/queue")).body
        view = app.handle(UIRequest("GET", "/s3/queue/1"))
        assert view.status == 200 and b"<secret>" not in view.body
        assert (b"private-error" in view.body) == queue.diagnostics
        assert (b"&lt;secret&gt;" in view.body) == queue.diagnostics


def test_concurrent_admission_across_queues_and_discard() -> None:
    client = MemoryS3()
    spec = {"group": "shared", "on_conflict": "discard", "to": 2}
    queues = [S3Queue("b", client=client, name=f"mail-{i}") for i in range(8)]

    def send(q: S3Queue) -> int | None:
        return q.enqueue(job(queue=q.name, concurrency=spec)(lambda: None))

    with ThreadPoolExecutor(8) as pool:
        ids = list(pool.map(send, queues))
    assert ids.count(1) == 2 and ids.count(None) == 6
    winner = queues[ids.index(1)]
    assert winner.discard_job(1)
    assert send(winner) == 2
    with patch("firm.queue.cli.REGISTRY.all", return_value={}):
        assert len(_selected(winner, "mail-*", False)) == 8


def test_global_priority_rechecks_competing_queue() -> None:
    client = MemoryS3()
    a = S3Queue("b", client=client, name="a")
    b = S3Queue("b", client=client, name="b")
    seen = []

    @job(queue="a", priority=-1)
    def urgent() -> None:
        seen.append("urgent")

    @job(queue="b")
    def normal() -> None:
        seen.append("normal")

    b.enqueue(normal)
    poll = b._next_rank

    def race(*args: Any) -> tuple[int, bool, str, int] | None:
        if not a.size():
            a.enqueue(urgent)
        return poll(*args)

    with patch.object(b, "_next_rank", race):
        assert S3Worker(a, b, global_priority=True).run_once()
    assert seen == ["urgent"]


@pytest.mark.backend_contract
def test_live_s3_discovery_and_cache_batches(live_s3: tuple[Any, str, str]) -> None:
    client, bucket, prefix = live_s3
    cache = S3Cache(bucket, client=client, prefix=prefix, searchable_keys=True)
    reader = S3Cache(bucket, client=client, prefix=prefix, searchable_keys=True)
    cache.set_multi({"first": 1, "second": 2})
    assert reader.inspect_page(pattern="fir*")["rows"][0]["name"] == "first"
    assert cache.delete_multi(["first", "absent"]) == 1
    assert reader.get_multi(["first", "second"]) == {"first": None, "second": 2}
    large = "x" * (7 * 1024 * 1024)
    cache.set("big", large)
    cache.set_multi({"big": large + "!", "first": 3})
    assert reader.get("big") == large + "!"
    assert reader.get("first") == 3
    q = S3Queue(bucket, client=client, prefix=prefix, name="mail-a")
    q.register_queue()
    other = S3Queue(bucket, client=client, prefix=prefix, diagnostics=True)
    selected = _selected(other, "mail-*", False)
    assert any(item.name == "mail-a" and item.diagnostics for item in selected)


def test_get_multi_retries_when_commit_splits_read() -> None:
    client = MemoryS3()
    cache = S3Cache("b", client=client)
    cache.set_multi({"a": 1, "b": 2})
    read = cache._validated
    updated = {"a": 3, "b": 4}

    changed = False

    def race(path: str) -> dict[str, Any]:
        nonlocal changed
        value = read(path)
        if not changed:
            changed = True
            cache.set_multi(updated)
        return value

    with patch.object(cache, "_validated", race):
        assert cache.get_multi(updated) == updated


def test_staging_failure_releases_reservation_before_retry() -> None:
    q = S3Queue("b", client=MemoryS3())
    task = job(concurrency={"to": 1, "on_conflict": "discard"})(lambda: None)
    q.register_queue()
    with (
        patch.object(q.store, "put", side_effect=ValueError("rejected")),
        pytest.raises(ValueError),
    ):
        q.enqueue(task)
    assert q.enqueue(task) == 1


def test_lost_publication_response_retains_reservation() -> None:
    q = S3Queue("b", client=MemoryS3())
    task = job(concurrency={"to": 1, "on_conflict": "discard"})(lambda: None)
    swap = q.store.swap

    def lost(key: str, data: bytes, *, etag: str | None) -> bool:
        result = swap(key, data, etag=etag)
        if key == q.key:
            raise TimeoutError("lost confirmation")
        return result

    with patch.object(q.store, "swap", lost), pytest.raises(TimeoutError):
        q.enqueue(task)
    assert q.enqueue(task) is None
    assert q.run_once()


def test_global_drain_continues_after_32_scheduled_discards() -> None:

    client = MemoryS3()
    a = S3Queue("b", client=client)
    b = S3Queue("b", client=client, name="other")
    drop = job(priority=-1, concurrency={"on_conflict": "discard"})(lambda: None)
    a.enqueue(drop)
    held = a.claim()
    for _ in range(32):
        a.enqueue_in(timedelta(seconds=5), drop)
    b.enqueue(job(queue="other")(lambda: None))
    with patch("firm.queue.s3.now_utc", return_value=now_utc() + timedelta(seconds=10)):
        assert S3Worker(a, b, global_priority=True).drain() == 1
    a.acknowledge(held)


def test_large_batch_overwrite_and_cleanup() -> None:
    client = MemoryS3()
    cache = S3Cache("b", client=client)
    payload = "x" * (7 * 1024 * 1024)
    cache.set_multi({"large": payload, "version": 1})
    cache.set_multi({"large": payload + "!", "version": 2})
    assert cache.get("large") == payload + "!"
    assert cache.get("version") == 2
    assert not list(cache.store.iter_keys(cache.store.prefix + "cache-batches/v1/"))


@pytest.mark.parametrize("batch", [False, True])
def test_missing_key_revisions_fence_create_delete_cycles(batch: bool) -> None:
    client = MemoryS3()
    reader = S3Cache("b", client=client)
    writer = S3Cache("b", client=client)
    writer.set("y", 1)
    read = reader._validated
    remaining = 6

    def race(path: str) -> dict[str, Any]:
        nonlocal remaining
        doc = read(path)
        if remaining:
            remaining -= 1
            added, removed = ("x", "y") if path == reader._key("x") else ("y", "x")
            writer.set(added, 1)
            if batch:
                writer.delete_multi([removed])
            else:
                writer.delete(removed)
        return doc

    with patch.object(reader, "_validated", race):
        assert reader.get_multi(["x", "y"]) == {"x": None, "y": 1}


def test_waiters_across_queues_get_capacity_before_new_arrivals() -> None:
    client = MemoryS3()
    a = S3Queue("b", client=client)
    b = S3Queue("b", client=client, name="other")
    spec = {"group": "shared", "to": 1}
    task = job(concurrency=spec)(lambda: None)
    urgent = job(queue="other", priority=-1, concurrency=spec)(lambda: None)
    a.enqueue(task)
    a.enqueue(task)
    b.enqueue(urgent)
    assert a.discard_job(1)
    assert a.size() == 0 and b.size() == 1
    assert a.enqueue(job(concurrency={**spec, "on_conflict": "discard"})(lambda: None)) is None
    assert b.clear() == 1 and a.size() == 1


def test_lost_permit_response_before_publication_is_released() -> None:
    q = S3Queue("b", client=MemoryS3())
    task = job(concurrency={"to": 1, "on_conflict": "discard"})(lambda: None)
    swap = q.store.swap

    def lost(key: str, data: bytes, *, etag: str | None) -> bool:
        result = swap(key, data, etag=etag)
        if etag is None and "/groups/" in key:
            raise TimeoutError("lost confirmation")
        return result

    with patch.object(q.store, "swap", lost), pytest.raises(TimeoutError):
        q.enqueue(task)
    assert q.enqueue(task) == 1


def test_large_staged_entry_survives_interrupted_compaction() -> None:
    cache = S3Cache("b", client=MemoryS3(), on_error=lambda exc: None)
    cache.set("key", "x" * 512)
    swap = cache.store.swap

    def stop_compaction(key: str, data: bytes, *, etag: str | None) -> bool:
        if key == cache._key("key") and "value" in json.loads(data):
            raise TimeoutError("compaction unavailable")
        return swap(key, data, etag=etag)

    with (
        patch("firm.cache.s3_batch.MAX_OBJECT_BYTES", 1000),
        patch.object(cache.store, "swap", stop_compaction),
    ):
        cache.set_multi({"key": "y" * 512})
    assert cache.get("key") == "y" * 512
    assert cache.delete("key")


def test_unpublished_waiters_expire_but_live_waiters_keep_order() -> None:
    q = S3Queue("b", client=MemoryS3())
    task = job(concurrency={"to": 1, "duration": 2})(lambda: None)
    q.enqueue(task)
    held = q.claim()
    swap = q.store.swap

    def timeout(key: str, data: bytes, *, etag: str | None) -> bool:
        if key == q.key:
            raise TimeoutError("uncertain page publication")
        return swap(key, data, etag=etag)

    with patch.object(q.store, "swap", timeout), pytest.raises(TimeoutError):
        q.enqueue_many([(task, (), {})] * 2)
    first = q.enqueue(task)
    second = q.enqueue(task)
    q.acknowledge(held)
    later = now_utc() + timedelta(seconds=6000)
    with (
        patch("firm.queue.s3.now_utc", return_value=later),
        patch("firm.queue.s3_groups.now_utc", return_value=later),
    ):
        assert q.size() == 1
        claim = q.claim()
        assert claim.id == first
        q.acknowledge(claim)
        assert q.claim().id == second


def test_racing_retries_release_losing_reservations() -> None:
    from threading import Barrier

    client = MemoryS3()
    a, b = S3Queue("b", client=client), S3Queue("b", client=client)
    task = job(concurrency={"to": 1, "on_conflict": "discard"})(lambda: None)
    a.enqueue(task)
    a.fail(a.claim())
    barrier = Barrier(2)

    def retry(q: S3Queue) -> bool:
        reserve = q._reserve

        def race(row: dict[str, Any]) -> bool:
            result = reserve(row)
            barrier.wait(timeout=5)
            return result

        with patch.object(q, "_reserve", race):
            return q.retry(1)

    with ThreadPoolExecutor(2) as pool:
        assert sum(pool.map(retry, [a, b])) == 1
    assert a.enqueue(task) is None
    assert a.run_once()
    assert a.enqueue(task) is not None


@pytest.mark.parametrize("background", [False, True])
def test_expiry_scan_leaves_active_batch_alone(background: bool) -> None:
    client = MemoryS3()
    writer, reader = S3Cache("b", client=client), S3Cache("b", client=client)
    writer.set_multi({"x": 1, "y": 1})
    swap = writer.store.swap

    def race(key: str, data: bytes, *, etag: str | None) -> bool:
        result = swap(key, data, etag=etag)
        if "transaction" in json.loads(data):
            assert (reader.expiry.run_once() if background else reader.expire()) == 0
        return result

    with patch.object(writer.store, "swap", race):
        writer.set_multi({"x": 2, "y": 2})
    assert reader.get_multi(["x", "y"]) == {"x": 2, "y": 2}


def test_multi_reads_use_one_expiry_instant() -> None:
    cache = S3Cache("b", client=MemoryS3(), max_age=1)
    start = now_utc()
    with patch("firm.cache.s3.now_utc", return_value=start) as clock:
        cache.set_multi({"x": 1, "y": 2})

        def slow(key: str) -> int:
            clock.return_value = start + timedelta(seconds=2)
            return 42

        assert cache.fetch_multi(["x", "missing", "y"], slow) == {"x": 1, "missing": 42, "y": 2}
        clock.side_effect = [start, start + timedelta(seconds=2)]
        assert cache.get_multi(["x", "y"]) == {"x": 1, "y": 2}


def test_expired_claim_is_not_discarded_when_a_waiter_takes_capacity() -> None:
    q = S3Queue("b", client=MemoryS3())
    group = {"group": "shared", "duration": 2}
    first = q.enqueue(job(concurrency={**group, "on_conflict": "discard"})(lambda: None))
    assert q.claim().id == first
    second = q.enqueue(job(concurrency=group)(lambda: None))
    later = now_utc() + timedelta(seconds=5)
    with (
        patch("firm.queue.s3.now_utc", return_value=later),
        patch("firm.queue.s3_groups.now_utc", return_value=later),
    ):
        claim = q.claim()
        assert claim.id == second
        q.acknowledge(claim)
        assert q.claim().id == first


def test_clear_does_not_cascade_after_reservation_expiry_across_pages() -> None:
    q = S3Queue("b", client=MemoryS3())
    task = job(concurrency={"duration": 2})(lambda: None)
    q.enqueue(task)
    q.enqueue_many([(task, (), {})] * 128)
    later = now_utc() + timedelta(seconds=5)
    with (
        patch("firm.queue.s3.now_utc", return_value=later),
        patch("firm.queue.s3_groups.now_utc", return_value=later),
    ):
        assert q.size() == 1
        assert q.clear() == 1
        assert q.summary()["blocked"] == 127
        assert q.size() == 1


def test_cache_partial_read_failure_preserves_hits_and_reports_strict_error() -> None:
    errors: list[BaseException] = []
    cache = S3Cache("b", client=MemoryS3(), on_error=errors.append)
    cache.set_multi({"x": 1, "y": 2})
    read = cache._validated

    def unavailable(path: str) -> dict[str, Any]:
        if path == cache._key("x"):
            raise TimeoutError("offline")
        return read(path)

    with patch.object(cache, "_validated", unavailable):
        assert cache.get_multi(["x", "y"]) == {"x": None, "y": 2}
        with pytest.raises(TimeoutError):
            cache.fetch_multi(["x", "y"], lambda _: 3)
    assert len(errors) == 2
    assert cache.get("x") == 1


def test_slow_publication_does_not_discard_accepted_job() -> None:
    client = MemoryS3()
    a = S3Queue("b", client=client)
    b = S3Queue("b", client=client, name="other")
    spec = {"group": "shared", "duration": 2, "on_conflict": "discard"}
    task = job(concurrency=spec)(lambda: None)
    other = job(queue="other", concurrency=spec)(lambda: None)
    put = a.store.put
    later = now_utc() + timedelta(seconds=5)

    def slow(key: str, data: bytes) -> Any:
        if key.startswith(a._payloads):
            with (
                patch("firm.queue.s3.now_utc", return_value=later),
                patch("firm.queue.s3_groups.now_utc", return_value=later),
            ):
                assert b.enqueue(other) == 1
        return put(key, data)

    with patch.object(a.store, "put", slow):
        assert a.enqueue(task) == 1
    with (
        patch("firm.queue.s3.now_utc", return_value=later),
        patch("firm.queue.s3_groups.now_utc", return_value=later),
    ):
        assert a.claim() is None
        assert b.clear() == 1
        assert a.claim().id == 1


def test_clear_reranks_due_jobs_when_another_worker_claims() -> None:
    client = MemoryS3()
    queue, worker = S3Queue("b", client=client), S3Queue("b", client=client)
    task = job(concurrency={"to": 2})(lambda: None)
    due = now_utc() + timedelta(hours=1)
    ids = [queue.enqueue_at(due, task) for _ in range(3)]
    swap = queue.store.swap
    claimed = []

    def race(key: str, data: bytes, *, etag: str | None) -> bool:
        if key == queue.key and not claimed:
            claimed.append(worker.claim())
        return swap(key, data, etag=etag)

    with (
        patch("firm.queue.s3.now_utc", return_value=due),
        patch("firm.queue.s3_groups.now_utc", return_value=due),
        patch.object(queue.store, "swap", race),
    ):
        assert queue.clear() == 1
        assert claimed[0].id == ids[0]
        assert queue.job_detail(ids[1]) is None
        assert queue.claim().id == ids[2]


def test_clear_rechecks_priority_after_late_scheduled_publication() -> None:
    client = MemoryS3()
    queue, publisher = S3Queue("b", client=client), S3Queue("b", client=client)
    spec = {"group": "shared", "to": 1}
    normal = job(priority=5, concurrency=spec)(lambda: None)
    urgent = job(priority=1, concurrency=spec)(lambda: None)
    due = now_utc() + timedelta(hours=1)
    original = queue.enqueue_at(due, normal)
    swap = queue.store.swap
    published = []

    def race(key: str, data: bytes, *, etag: str | None) -> bool:
        if key == queue.key and not published:
            # The publisher admitted scheduled work before the cutoff, but its
            # page only became visible during the first conditional delete.
            published.append(publisher.enqueue_at(due, urgent))
            assert publisher.job_detail(original)["state"] == "blocked"
        return swap(key, data, etag=etag)

    with patch("firm.queue.s3.now_utc", return_value=due), patch.object(queue.store, "swap", race):
        assert queue.clear() == 0
        assert queue.claim().id == published[0]
        assert queue.job_detail(original)["state"] == "blocked"
