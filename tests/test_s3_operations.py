"""Cross-process S3 queue publication and operations."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from unittest.mock import patch

import pytest

from firm._core.clock import now_utc
from firm._core.s3.objects import ObjectConflict
from firm.queue import S3Queue, job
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
