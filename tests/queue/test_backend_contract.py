"""One set of observable queue outcomes across SQL and S3. No SQL state assertions."""

from datetime import timedelta
from typing import Any

import pytest

from firm._core.clock import now_utc
from firm._core.config import Runtime
from firm.queue import S3Queue, job, queues, schema
from firm.queue.config import QueueSettings
from firm.queue.dispatcher import dispatch_once
from firm.queue.enqueue import enqueue
from firm.queue.scheduler import RecurringTask, Scheduler
from firm.queue.worker import run_ready


class SQLQueue:
    """Adapt only the entry points to the common single-worker test protocol."""

    def __init__(self, url):
        self.runtime = Runtime(QueueSettings(database_url=url))
        schema.create_all(self.runtime.engine)

    def enqueue(self, task, *args, **kwargs):
        return enqueue(task, args, kwargs, runtime=self.runtime)

    def enqueue_in(self, delay, task, *args, **kwargs):
        return enqueue(task, args, kwargs, runtime=self.runtime, scheduled_at=now_utc() + delay)

    def run_once(self):
        dispatch_once(self.runtime)
        return bool(run_ready(self.runtime, limit=1))

    def set_paused(self, paused):
        (queues.pause if paused else queues.resume)(self.runtime, "default")

    def tick(self, tasks, *, now):
        scheduler = Scheduler(self.runtime, tasks)
        scheduler.sync_tasks()
        return scheduler.tick(at=now)

    def size(self):
        return queues.size(self.runtime, "default")

    def latency(self):
        return queues.latency(self.runtime, "default")

    def clear(self):
        return queues.clear(self.runtime, "default")

    def drain(self, limit):
        return run_ready(self.runtime, limit=limit)

    def close(self):
        self.runtime.reset()


@pytest.fixture
def worker(contract_backend):
    q = (
        S3Queue(**contract_backend, on_error=lambda exc: None)
        if "bucket" in contract_backend
        else SQLQueue(contract_backend["database_url"])
    )
    try:
        yield q
    finally:
        q.close()


def test_priority_fifo_pause_and_arguments(worker):
    seen = []

    @job()
    def normal(n, *, tag):
        seen.append((n, tag))

    @job(priority=-1)
    def urgent():
        seen.append("first")

    worker.set_paused(True)
    worker.enqueue(normal, 1, tag="a")
    worker.enqueue(normal, 2, tag="b")
    worker.enqueue(urgent)
    assert not worker.run_once() and not seen
    worker.set_paused(False)
    assert all(worker.run_once() for _ in range(3))
    assert seen == ["first", (1, "a"), (2, "b")]
    assert not worker.run_once()


def test_due_and_future(worker):
    seen = []
    task = job()(lambda n: seen.append(n))
    worker.enqueue_in(timedelta(days=1), task, "later")
    worker.enqueue_in(timedelta(seconds=-1), task, "due")
    assert worker.run_once() and not worker.run_once()
    assert seen == ["due"]


@pytest.mark.parametrize("succeeds", [False, True])
def test_retry_limit(worker, succeeds):
    seen = []

    @job(attempts=2, backoff=0)
    def work():
        seen.append(1)
        if len(seen) == 1 or not succeeds:
            raise RuntimeError("expected")
        seen.append(2)

    worker.enqueue(work)
    assert worker.run_once() and worker.run_once() and not worker.run_once()
    assert seen == ([1, 1, 2] if succeeds else [1, 1])


def test_cron_repeated_tick(worker):
    seen = []
    tasks = [RecurringTask("daily", "0 0 * * *", job()(lambda: seen.append(1)))]
    now = now_utc()
    assert worker.tick(tasks, now=now) == 1
    assert worker.run_once()
    assert worker.tick(tasks, now=now) == 0
    assert not worker.run_once() and seen == [1]


def test_group_releases_after_failure(worker):
    seen = []

    @job(concurrency={"to": 1})
    def work(n):
        seen.append(n)
        if n == 1:
            raise ValueError("expected")

    worker.enqueue(work, 1)
    worker.enqueue(work, 2)
    assert worker.run_once() and worker.run_once() and not worker.run_once()
    assert seen == [1, 2]


def test_clear_preserves_scheduled_and_completed_work(worker):
    seen = []
    task = job()(lambda x: seen.append(x))
    worker.enqueue(task, 1)
    worker.enqueue(task, 2)
    worker.enqueue_in(timedelta(days=1), task, 3)
    assert worker.size() == 2 and worker.latency() >= 0
    assert worker.drain(1) == 1 and seen == [1]
    assert worker.clear() == 1 and worker.size() == worker.latency() == 0
    assert worker.clear() == 0 and not worker.run_once()


def test_async_handler_and_paused_drain(worker):
    seen = []

    @job()
    async def work(n):
        seen.append(n)

    worker.set_paused(True)
    worker.enqueue(work, 7)
    assert worker.drain(3) == 0 and not seen
    worker.set_paused(False)
    assert worker.drain(3) == 1 and seen == [7]


def test_failure_after_await_retries(worker):
    import asyncio

    attempts = []

    @job(attempts=2, backoff=0)
    async def work():
        await asyncio.sleep(0)
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError("expected")

    worker.enqueue(work)
    assert worker.run_once() and worker.run_once() and not worker.run_once()
    assert attempts == [1, 1]


def test_discard_scheduled_and_retain_finished(contract_backend: dict[str, Any]) -> None:
    from firm.queue import maintenance

    if "bucket" in contract_backend:
        worker = S3Queue(**contract_backend, preserve_finished_jobs=True)
        discard = worker.discard_job
        clear = worker.clear_finished
    else:
        worker = SQLQueue(contract_backend["database_url"])
        from functools import partial

        discard = partial(maintenance.discard_job, worker.runtime)
        clear = partial(maintenance.clear_finished, worker.runtime)
    try:
        task = job()(lambda: object())
        future = worker.enqueue_in(timedelta(days=1), task)
        assert discard(future) and not discard(future)
        worker.enqueue(task)
        worker.enqueue(task)
        assert worker.drain(3) == 2
        assert clear(older_than=timedelta(days=1)) == 0
        assert clear(batch_size=1) == 1
        assert clear() == 1
        assert clear() == 0
    finally:
        worker.close()


def test_immediate_discard_at_enqueue_and_release(worker: SQLQueue | S3Queue) -> None:
    task = job(concurrency={"on_conflict": "discard", "to": 1})(lambda: None)
    assert worker.enqueue(task) is not None
    assert worker.enqueue(task) is None
    assert worker.size() == 1
    assert worker.run_once()
    assert worker.enqueue(task) is not None
    assert worker.clear() == 1
    assert worker.enqueue(task) is not None


def test_blocked_admission_and_delayed_job(worker: SQLQueue | S3Queue) -> None:
    task = job(concurrency={"on_conflict": "block", "to": 1})(lambda: None)
    assert worker.enqueue(task) is not None
    assert worker.enqueue(task) is not None
    assert worker.enqueue_in(timedelta(days=1), task) is not None
    assert worker.size() == 1
    assert worker.run_once() and worker.size() == 1
    assert worker.run_once() and not worker.run_once()


def test_global_priority_across_named_queues(contract_backend: dict[str, Any]) -> None:
    from firm.queue import S3Worker

    seen = []

    @job(queue="a", priority=9)
    def later() -> None:
        seen.append(9)

    @job(queue="b", priority=1)
    def first() -> None:
        seen.append(1)

    if "bucket" in contract_backend:
        with S3Queue(**contract_backend, name="a") as a, S3Queue(**contract_backend, name="b") as b:
            a.enqueue(later)
            b.enqueue(first)
            assert a.queue_names() == ["a", "b"]
            assert S3Worker(a, b, global_priority=True).drain() == 2
    else:
        sql = SQLQueue(contract_backend["database_url"])
        try:
            sql.enqueue(later)
            sql.enqueue(first)
            assert sql.drain(2) == 2
        finally:
            sql.close()
    assert seen == [1, 9]


def test_clear_hands_reserved_capacity_to_blocked_work(worker: SQLQueue | S3Queue) -> None:
    task = job(concurrency={"to": 1})(lambda: None)
    worker.enqueue(task)
    worker.enqueue(task)
    assert worker.clear() == 1
    assert worker.size() == 1
    assert worker.run_once() and not worker.run_once()


def test_only_one_blocked_job_promoted_per_slot(worker: SQLQueue | S3Queue) -> None:
    task = job(concurrency={"to": 1})(lambda: None)
    for _ in range(3):
        worker.enqueue(task)
    assert worker.run_once()
    assert worker.size() == 1
    assert worker.clear() == 1
    assert worker.size() == 1
    assert worker.run_once() and not worker.run_once()


@pytest.mark.parametrize("bulk", [False, True])
def test_retry_then_clear_does_not_inflate_capacity(worker: SQLQueue | S3Queue, bulk: bool) -> None:
    from firm.queue import maintenance

    @job(concurrency={"to": 1, "on_conflict": "discard"})
    def fails() -> None:
        raise ValueError("boom")

    ident = worker.enqueue(fails)
    assert worker.run_once()
    if isinstance(worker, SQLQueue):
        if bulk:
            assert maintenance.retry_all_failed(worker.runtime) == 1
        else:
            assert maintenance.retry_failed(worker.runtime, ident)
    else:
        assert worker.retry_all() == 1 if bulk else worker.retry(ident)
    assert worker.clear() == 1
    assert worker.enqueue(fails) is not None
    assert worker.enqueue(fails) is None


@pytest.mark.parametrize("bulk", [False, True])
def test_manual_retries_queue_for_one_slot(worker: SQLQueue | S3Queue, bulk: bool) -> None:
    from firm.queue import maintenance

    @job(concurrency={"to": 1, "on_conflict": "discard"})
    def fails() -> None:
        raise ValueError("boom")

    ids = []
    for _ in range(3):
        ids.append(worker.enqueue(fails))
        assert worker.run_once()
    if isinstance(worker, SQLQueue):
        if bulk:
            assert maintenance.retry_all_failed(worker.runtime) == 3
        else:
            assert all(maintenance.retry_failed(worker.runtime, i) for i in ids)
    elif bulk:
        assert worker.retry_all() == 3
    else:
        assert all(worker.retry(i) for i in ids)
    assert worker.enqueue(fails) is None
    for _ in range(3):
        assert worker.size() == 1
        assert worker.clear() == 1
    assert worker.enqueue(fails) is not None
