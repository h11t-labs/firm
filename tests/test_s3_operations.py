"""Cross-process S3 queue publication and operations."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import Any
from unittest.mock import patch

import pytest

from firm._core.clock import now_utc
from firm._core.s3.objects import ObjectConflict
from firm.queue import S3Queue, job
from firm.queue.s3 import Claim
from firm.queue.scheduler import RecurringTask
from firm.ui import build_dashboard
from firm.ui.app import DashboardApp, UIRequest
from tests.audit.conftest import MemoryS3


def test_atomic_batch_and_crash_collection():
    client = MemoryS3()
    q = S3Queue("b", client=client)
    work = job()(lambda: None)
    with patch.object(q.store, "swap", side_effect=TimeoutError), pytest.raises(TimeoutError):
        q.enqueue_many([(work, (), {})] * 2)
    assert q.claim() is None
    assert q.sweep_arguments(dry_run=False) == 0
    assert q.enqueue_many([(work, (), {})] * 127) == list(range(1, 128))
    assert q.sweep_arguments() == q.sweep_arguments(dry_run=False) == 2
    assert q.sweep_arguments() == 0 and q.run_once()
    assert q.enqueue_many([(work, (), {})] * 2) == [129, 130]
    with pytest.raises(ValueError):
        q.enqueue_many([(work, (), {})] * 129)


def test_cron_race_survives_drain_and_rollover():
    client = MemoryS3()
    work = job()(lambda: None)
    task = RecurringTask("daily", "0 0 * * *", work)
    q = S3Queue("b", client=client)
    now = now_utc()
    with ThreadPoolExecutor(8) as pool:
        assert (
            sum(pool.map(lambda _: S3Queue("b", client=client).tick([task], now=now), range(16)))
            == 1
        )
    assert q.run_once()
    q.enqueue_many([(work, (), {})] * 128)
    assert q.tick([task], now=now) == 0
    assert q.tick([task], now=now + timedelta(days=1)) == 1


def test_shared_permits_block_discard_and_expire():
    client = MemoryS3()
    a = S3Queue("b", client=client, lease_seconds=10)
    b = S3Queue("b", client=client, name="other")
    spec = {"group": "g", "key": lambda x: x}
    a.enqueue(job(concurrency=spec)(lambda x: None), 1)
    first = a.claim()
    other = job(queue="other", concurrency=spec)(lambda x: None)
    b.enqueue(other, 1)
    b.enqueue(other, 2)
    second = b.claim()
    assert second.id == 2
    b.acknowledge(second)
    assert b.claim() is None
    drop = job(concurrency={**spec, "on_conflict": "discard"})(lambda x: None)
    a.enqueue(drop, 1)
    assert a.claim() is None and len(a.inspect_page()["rows"]) == 1
    a.renew(first)
    with patch("firm.queue.s3_groups.now_utc", return_value=now_utc() + timedelta(seconds=11)):
        fresh = b.claim()
        assert fresh.id == 1
        with pytest.raises(ObjectConflict):
            a.renew(first)
        b.acknowledge(fresh)


def test_dashboard_results_and_pause():
    client = MemoryS3()
    q = S3Queue("b", client=client, keep_results=True)

    @job()
    async def work():
        return "sensitive"

    q.tick([RecurringTask("refresh", "* * * * *", work)])
    app = DashboardApp(build_dashboard(queue_s3=q))

    def post(path):
        return app.handle(UIRequest("POST", "/s3/queue/" + path)).status

    assert post("pause") == 303 and not S3Queue("b", client=client).run_once()
    assert post("resume") == 303 and q.run_once()
    assert q.claim() is None
    assert S3Queue("b", client=client).result(1) == "sensitive"
    response = app.handle(UIRequest("GET", "/s3/queue"))
    assert response.status == 200 and b"sensitive" not in response.body
    assert b"Forget result" in response.body and b"Last recurring" in response.body
    assert post("1/forget") == 303
    with pytest.raises(KeyError):
        q.result(1)


def test_local_backpressure_rejects_before_upload_then_recovers():
    from threading import Event

    client = MemoryS3()
    q = S3Queue("b", client=client, max_publishers=1)
    work = job()(lambda: None)
    entered, resume = Event(), Event()

    def stall(*args):
        entered.set()
        assert resume.wait(10)
        raise TimeoutError

    with patch.object(q, "_prepare", side_effect=stall), ThreadPoolExecutor(1) as pool:
        first = pool.submit(q.enqueue, work)
        try:
            assert entered.wait(5)
            before = client.request_count
            with pytest.raises(BlockingIOError):
                q.enqueue_many([(work, (), {})])
            assert client.request_count == before
            assert q.publisher_status() == {"active": 1, "limit": 1, "rejected": 1}
        finally:
            resume.set()
        with pytest.raises(TimeoutError):
            first.result()
    assert q.enqueue(work) == 1
    app = DashboardApp(build_dashboard(queue_s3=q))
    assert b"Local publishers 0 / 1" in app.handle(UIRequest("GET", "/s3/queue")).body


def test_scoped_s3_enqueue_and_nested_async_work():
    from firm.queue import S3Worker, use_s3

    client = MemoryS3()
    seen = []
    with (
        S3Queue("b", client=client) as first,
        S3Queue("b", client=client, name="reports") as reports,
    ):

        @job(queue="reports")
        def child(value):
            seen.append(value)

        @job()
        async def parent():
            child.enqueue("nested")

        with use_s3(first):
            with pytest.raises(ValueError, match="reports"):
                child.enqueue("missing")
            with use_s3(reports):
                child.enqueue_at(now_utc(), "direct")
            parent.enqueue_in(timedelta(seconds=-1))
        worker = S3Worker(first, reports)
        assert worker.drain(1) == 1 and not seen
        assert worker.drain() == 2
        assert seen == ["direct", "nested"]


def test_s3_worker_threads_lifecycle_and_presence():
    from threading import Barrier, Event

    client = MemoryS3()
    gate = Barrier(3, timeout=10)
    release = Event()
    errors = []
    with S3Queue("b", client=client, on_error=errors.append) as q:

        @job()
        def work():
            gate.wait()
            assert release.wait(10)

        q.enqueue(work)
        q.enqueue(work)
        worker = q.worker(threads=2)
        with patch("firm.queue.s3_runtime.HOOKS.fire") as fire:
            worker.start()
            try:
                gate.wait()
                assert q.summary()["claimed"] == 2
                assert [v["threads"] for v in q.workers().values()] == [2]
            finally:
                release.set()
                worker.stop(timeout=None)
            assert [c.args[0] for c in fire.call_args_list] == [
                "worker_start",
                "worker_stop",
                "worker_exit",
            ]
        assert not errors and not q.workers()
        assert q.size() == 0


def test_s3_clear_and_filtered_dashboard():
    q = S3Queue("b", client=MemoryS3(), on_error=lambda exc: None)

    @job()
    def bad():
        raise ValueError("sensitive message")

    q.enqueue(bad)
    assert q.drain() == 1
    q.enqueue(bad)
    active = q.claim()
    q.enqueue_in(timedelta(days=1), bad)
    q.enqueue(bad)
    assert q.size() == 1
    app = DashboardApp(build_dashboard(queue_s3=q))
    view = app.handle(UIRequest("GET", "/s3/queue", query="state=failed"))
    assert b"ValueError" in view.body and b"sensitive message" not in view.body
    assert b"scheduled</td>" not in view.body
    assert app.handle(UIRequest("GET", "/s3/queue", query="state=oops")).status == 400
    assert app.handle(UIRequest("POST", "/s3/queue/clear")).status == 303
    assert q.size() == 0 and q.summary()["scheduled"] == 1 and q.failed()
    q.acknowledge(active)


def test_claim_wins_race_with_clear():
    client = MemoryS3()
    q = S3Queue("b", client=client)
    q.enqueue(job()(lambda: None))
    other = S3Queue("b", client=client)
    swap = q.store.swap
    claimed = []

    def race(*args, **kw):
        claimed.append(other.claim())
        return swap(*args, **kw)

    with patch.object(q.store, "swap", side_effect=race):
        assert q.clear() == 0
    other.acknowledge(claimed[0])


def test_queue_permit_status():
    q = S3Queue("b", client=MemoryS3())
    task = job(concurrency={"group": "one", "key": lambda: "shared"})(lambda: None)
    q.enqueue(task)
    q.enqueue(task)
    active = q.claim()
    assert q.summary()["blocked"] == 1 and q.clear() == 0
    q.acknowledge(active)
    assert q.summary()["ready"] == 1 and q.clear() == 1


def test_s3_filtered_cursors_and_stale_worker():
    q = S3Queue("b", client=MemoryS3())
    task = job()(lambda: None)
    q.enqueue_many([(task, (), {})] * 3)
    q.fail(q.claim())
    q.fail(q.claim())
    page = q.inspect_page(limit=1, status="failed")
    assert page["rows"][0]["id"] == 2
    assert q.inspect_page(page["next"], status="failed")["rows"][0]["id"] == 1
    q.update_worker("ab", 3)
    app = DashboardApp(build_dashboard(queue_s3=q))
    with patch.object(q, "workers", side_effect=AssertionError("unexpected worker lookup")):
        assert b"Show worker heartbeats" in app.handle(UIRequest("GET", "/s3/queue")).body
    assert b"1 active" in app.handle(UIRequest("GET", "/s3/queue", query="workers=1")).body
    with patch("firm.queue.s3_publish.now_utc", return_value=now_utc() + timedelta(seconds=100)):
        assert not q.workers()
        q.update_worker("cd", 1)
        assert list(q.workers()) == ["cd"]


def test_retry_all_rechecks_state_across_pages():
    q = S3Queue("b", client=MemoryS3())
    task = job()(lambda: None)
    q.enqueue_many([(task, (), {})] * 128)
    q.enqueue(task)
    q.fail(q.claim())
    for _ in range(126):
        q.acknowledge(q.claim())
    owned = q.claim()
    q.fail(q.claim())
    app = DashboardApp(build_dashboard(queue_s3=q))
    assert app.handle(UIRequest("POST", "/s3/queue/retry-all")).status == 303
    assert q.size() == 2 and q.retry_all() == 0 and not q.failed()
    q.acknowledge(owned)


def test_overview_limits_and_redaction():
    from firm.cache import S3Cache
    from firm.channel import S3Channel

    client = MemoryS3()
    cache = S3Cache("b", client=client)
    bus = S3Channel("b", client=client)
    for k in ("secret-a", "secret-b"):
        cache.set(k, "private")
        bus.broadcast(k, "private")
    bus.broadcast("secret-b", "private")
    overview = bus.overview(1)
    assert len(overview["recent"]) == 1
    assert overview["top"][0]["messages"] == 2
    assert len(cache.overview(1)["recent"]) == 1
    app = DashboardApp(build_dashboard(cache_s3=cache, channel_s3=bus))
    for part, title in (("cache", b"Recent entries"), ("channels", b"Busiest channels")):
        result = app.handle(UIRequest("POST", f"/s3/{part}/summary"))
        assert result.status == 200 and title in result.body
        assert b"secret-" not in result.body and b"private" not in result.body


def test_multi_queue_cli_drain_respects_explicit_order():
    from click.testing import CliRunner

    from firm.queue.cli import main

    client = MemoryS3()
    seen = []

    @job(queue="mail")
    def mail():
        seen.append("mail")

    @job(queue="audit")
    def audit():
        seen.append("audit")

    S3Queue("b", client=client, name="mail").enqueue(mail)
    S3Queue("b", client=client, name="audit").enqueue(audit)
    with patch("boto3.client", return_value=client), patch.object(client, "close", create=True):
        result = CliRunner().invoke(
            main, ["s3", "--bucket", "b", "drain", "--queues", "audit,mail", "--import", __name__]
        )
        assert result.exit_code == 0, result.exception
        assert seen == ["audit", "mail"]


def test_mixed_permit_policies_preserve_only_blocked_job():
    q = S3Queue("b", client=MemoryS3())
    spec = {"group": "shared", "key": lambda: "key"}
    block = job(concurrency=spec)(lambda: None)
    drop = job(concurrency={**spec, "on_conflict": "discard"})(lambda: None)
    q.enqueue(block)
    held = q.claim()
    q.enqueue(block)
    q.enqueue(drop)
    assert q.claim() is None
    q.acknowledge(held)
    assert q.drain() == 1


def test_discard_progress_does_not_exhaust_claim_retries():
    q = S3Queue("b", client=MemoryS3())
    drop = job(concurrency={"on_conflict": "discard"})(lambda: None)
    q.enqueue(drop)
    held = q.claim()
    q.enqueue_many([(drop, (), {})] * 32)
    q.enqueue(job()(lambda: None))
    assert q.drain() == 1
    q.acknowledge(held)


def test_continuous_worker_survives_sweep_error():
    from click.testing import CliRunner

    from firm.queue.cli import main

    client = MemoryS3()
    with (
        patch("boto3.client", return_value=client),
        patch.object(client, "close", create=True),
        patch("firm.queue.cli.S3Worker") as worker,
        patch.object(S3Queue, "sweep_arguments", side_effect=[TimeoutError(), 0]) as sweep,
        patch("time.sleep", side_effect=KeyboardInterrupt),
    ):
        result = CliRunner().invoke(
            main,
            [
                "s3",
                "--bucket",
                "b",
                "work",
                "--queues",
                "a,b",
                "--import",
                __name__,
                "--sweep-interval",
                "10",
            ],
        )
    assert sweep.call_count == 2
    assert "TimeoutError" in result.stderr
    worker.return_value.start.assert_called_once()
    worker.return_value.stop.assert_called_once()


@pytest.mark.parametrize(
    ("code", "recover", "attempts"),
    [("SlowDownWrite", True, 2), ("SlowDown", False, 6), ("AccessDenied", False, 1)],
)
def test_post_commit_throttle_does_not_repeat_handler(code, recover, attempts):
    errors = []
    calls = []
    client = MemoryS3()
    q = S3Queue("b", client=client, on_error=errors.append)
    task = job()(lambda: calls.append("once"))
    q.enqueue(task)
    delete = client.delete_objects

    def throttle(**kwargs):
        if recover and mocked.call_count > 1:
            return delete(**kwargs)
        return {"Errors": [{"Code": code, "Key": kwargs["Delete"]["Objects"][0]["Key"]}]}

    with (
        patch.object(client, "delete_objects", side_effect=throttle) as mocked,
        patch("firm.queue.s3.time.sleep"),
    ):
        assert q.run_once()
        assert mocked.call_count == attempts
    assert q.claim() is None
    assert calls == ["once"]
    assert len(errors) == int(not recover)
    assert q.sweep_arguments() == int(not recover)


def test_hot_queue_stages_each_argument_once_and_drains_across_pages():
    from threading import Barrier
    from time import sleep

    client = MemoryS3()
    work = job()(lambda i: i)
    gate = Barrier(64, timeout=30)
    with S3Queue("b", client=client) as queue:
        put = queue.store.put

        def stage(*args, **kwargs):
            # Make the interval between reading the tail and committing it observable.
            sleep(0.001)
            return put(*args, **kwargs)

        def publish(i):
            gate.wait()
            return queue.enqueue_many([(work, (i,), {})] * 3)

        def consume(_):
            claim = queue.claim()
            assert claim is not None
            queue.acknowledge(claim)
            return claim.id

        with ThreadPoolExecutor(64) as pool:
            with patch.object(queue.store, "put", side_effect=stage) as uploads:
                batches = list(pool.map(publish, range(64)))
            assert (
                sum(call.args[0].startswith(queue._payloads) for call in uploads.call_args_list)
                == 192
            )
            assert uploads.call_count == 193  # One immutable queue registration.
            ids = {i for batch in batches for i in batch}
            assert len(ids) == 192
            assert set(pool.map(consume, range(192))) == ids
        assert queue.size() == 0
        assert not list(queue.store.iter_keys(queue._payloads))


def test_missing_argument_hook_can_claim_next_job():
    from threading import Thread

    recovered = []
    q = S3Queue("b", client=MemoryS3(), on_error=lambda exc: recovered.append(q.claim()))
    work = job()(lambda: None)
    q.enqueue(work)
    q.store.delete_keys(list(q.store.iter_keys(q._payloads)))
    second = q.enqueue(work)
    thread = Thread(target=q.claim, daemon=True)
    thread.start()
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert [claim.id for claim in recovered] == [second]
    q.acknowledge(recovered[0])


def test_stop_skips_waiting_claims():
    from threading import Barrier

    q = S3Queue("b", client=MemoryS3())
    q.enqueue(job()(lambda: None))
    worker = q.worker(threads=3)
    lock = q._claim_lock
    ready = Barrier(4, timeout=5)

    class WaitingLock:
        def __enter__(self):
            ready.wait()
            lock.acquire()

        def __exit__(self, *exc):
            lock.release()

    with ThreadPoolExecutor(3) as pool, patch.object(q, "_claim_lock", WaitingLock()):
        with lock:
            lanes = [pool.submit(worker.run_once) for _ in range(3)]
            ready.wait()
            worker.request_stop()
        assert [lane.result() for lane in lanes] == [False] * 3
    assert q.size() == 1


def test_selectors_priority_pause_and_order() -> None:
    from firm.queue import S3Worker
    from firm.queue.cli import _selected

    seen = []

    @job(queue="reports-z", priority=-10)
    def urgent() -> None:
        seen.append("urgent")

    @job(queue="reports-a")
    def normal() -> None:
        seen.append("normal")

    q = S3Queue("b", client=MemoryS3())
    a, z = _selected(q, "reports-a,reports-*", False)
    assert [a.name, z.name] == ["reports-a", "reports-z"]
    a.enqueue(normal)
    z.enqueue(urgent)
    assert S3Worker(a, z).run_once()
    a.enqueue(normal)
    worker = S3Worker(a, z, global_priority=True)
    assert worker.run_once()
    z.enqueue(urgent)
    z.set_paused(True)
    assert worker.run_once() and not worker.run_once()
    assert seen == ["normal", "urgent", "normal"]


def test_s3_filtered_actions_are_state_guarded() -> None:
    q = S3Queue("b", client=MemoryS3())
    work = job()(lambda n: n)
    q.enqueue_many([(work, ("private",), {})] * 3)
    q.fail(q.claim(), error=ValueError("private"))
    q.fail(q.claim(), error=RuntimeError("private"))
    app = DashboardApp(build_dashboard(queue_s3=q))
    view = app.handle(UIRequest("GET", "/s3/queue", query="exception=ValueError"))
    assert view.status == 200 and b"Retry selected" in view.body
    assert b"private" not in view.body and b"RuntimeError" not in view.body
    assert q.inspect_page(search="LAMBDA", class_name=work.class_name, exception="ValueError")[
        "rows"
    ] == [q.job_detail(1)]
    active = q.claim()
    assert not q.discard_job(active.id)
    assert app.handle(UIRequest("POST", "/s3/queue/3/discard-ready")).status == 409
    assert (
        app.handle(UIRequest("POST", "/s3/queue/bulk", body=b"id=1&id=3&action=retry")).status
        == 303
    )
    assert q.job_detail(1)["state"] == "ready" and q.job_detail(3)["state"] == "claimed"
    assert (
        app.handle(UIRequest("POST", "/s3/queue/bulk", body=b"id=1&id=2&action=discard")).status
        == 303
    )
    assert q.job_detail(1) and q.job_detail(2) is None
    q.acknowledge(active)
    assert app.handle(UIRequest("POST", "/s3/queue/1/discard-ready")).status == 303
    assert q.job_detail(1) is None


def test_background_refresh_and_worker_presence() -> None:
    from threading import Event

    q = S3Queue("b", client=MemoryS3())
    refreshed = Event()
    worker = q.worker(index_interval=0.1)
    with patch.object(q, "refresh_claim_index", side_effect=lambda: refreshed.set()):
        worker.start()
        try:
            assert refreshed.wait(5)
            info = next(iter(q.workers().values()))
            assert info["pid"] and info["host"] and info["started"]
        finally:
            worker.stop(timeout=None)
    assert not q.workers()


def test_job_discard_loses_to_concurrent_claim() -> None:
    client = MemoryS3()
    q = S3Queue("b", client=client)
    other = S3Queue("b", client=client)
    q.enqueue(job()(lambda: None))
    swap = q.store.swap
    claimed = []

    def race(*args: Any, **kwargs: Any) -> bool:
        claimed.append(other.claim())
        return swap(*args, **kwargs)

    with patch.object(q.store, "swap", side_effect=race):
        assert not q.discard_job(1, state="ready")
    other.acknowledge(claimed[0])


def test_s3_filtered_cache_and_topic_history() -> None:
    from firm.cache import S3Cache
    from firm.channel import S3Channel

    client = MemoryS3()
    cache = S3Cache("b", client=client)
    cache.set("private-key", "private-value")
    cache.set("other", "x" * 2048)
    channel = S3Channel("b", client=client)
    channel.broadcast_many("private-topic", ["private-message"] * 128)
    channel.broadcast("private-topic", "last")
    app = DashboardApp(build_dashboard(cache_s3=cache, channel_s3=channel))
    digest = cache._key("private-key").removeprefix(cache.root)
    view = app.handle(UIRequest("GET", "/s3/cache", query=f"hash={digest}&size=lt1k&age=1h"))
    assert view.status == 200 and b"private" not in view.body and b"live" in view.body
    assert app.handle(UIRequest("GET", "/s3/cache", query="hash=../")).status == 400
    assert cache.inspect_page(key_prefix=digest, min_byte_size=1024)["rows"] == []
    topic = channel.inspect_page()["rows"][0]["topic"]
    view = app.handle(UIRequest("GET", "/s3/channels", query=f"topic={topic}"))
    assert view.status == 200 and b"private" not in view.body and b"cursor=105" in view.body
    assert channel.message_page(topic, "105")["rows"][0]["sequence"] == 104
    assert not channel.message_page(topic, until="2000-01-01T00:00")["rows"]
    assert app.handle(UIRequest("GET", "/s3/channels", query="topic=../")).status == 400


def test_s3_queue_totals_group_failures() -> None:
    q = S3Queue("b", client=MemoryS3())
    task = job()(lambda: None)
    q.enqueue(task)
    q.fail(q.claim(), error=RuntimeError("private"))
    view = DashboardApp(build_dashboard(queue_s3=q)).handle(UIRequest("POST", "/s3/queue/summary"))
    assert view.status == 200 and b"Failed jobs by exception" in view.body
    assert q.overview()["exceptions"] == [{"exception": "RuntimeError", "failed": 1}]
    assert q.overview()["top"] == [{"job": task.class_name, "jobs": 1}]


def test_global_worker_rechecks_priority_after_lost_claim() -> None:
    from firm.queue import S3Worker

    seen = []
    client = MemoryS3()
    a = S3Queue("b", client=client)
    b = S3Queue("b", name="other", client=client)

    @job(priority=0)
    def first() -> None:
        seen.append(0)

    @job(queue="other", priority=1)
    def second() -> None:
        seen.append(1)

    @job(priority=2)
    def third() -> None:
        seen.append(2)

    a.enqueue(first)
    a.enqueue(third)
    b.enqueue(second)
    worker = S3Worker(a, b, global_priority=True)
    take = a._take

    def race(ident: int, blocked: set[str]) -> tuple[Claim | None, bool]:
        assert S3Queue("b", client=client).run_once()
        return take(ident, blocked)

    with patch.object(a, "_take", side_effect=race):
        assert worker.run_once()
    assert seen == [0, 1]
    assert worker.run_once() and seen == [0, 1, 2]
