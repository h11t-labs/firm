"""Regression cases for interrupted publications, concurrency, CLI and UI operations."""

from __future__ import annotations

import re
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from threading import Barrier, Event
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from firm._core.clock import now_utc
from firm._core.s3.objects import ObjectConflict
from firm.cache import S3Cache
from firm.channel import S3Channel
from firm.queue import S3Queue, job
from firm.queue.cli import main
from firm.queue.scheduler import RecurringTask
from firm.queue.serialization import deserialize
from firm.ui import build_dashboard
from firm.ui.app import DashboardApp, Headers, UIRequest
from firm.ui.auth import BasicAuth
from tests.audit.conftest import MemoryS3


@pytest.fixture
def client():
    return MemoryS3()


@pytest.mark.parametrize("size", [1, 2, 63, 64, 127, 128])
def test_atomic_boundary(client, size):
    q = S3Queue("b", client=client)
    work = job()(lambda value: value)
    q.enqueue_many([(work, (0,), {})] * 127)
    calls = [(work, (i,), {}) for i in range(size)]
    ids = q.enqueue_many(calls)
    assert ids == list(range(128 if size == 1 else 129, 128 + size if size == 1 else 129 + size))
    assert len({q._job_page(i) for i in ids}) == 1
    assert len(q.inspect_page(limit=100)["rows"]) == 100
    before = client.request_count
    with pytest.raises((TypeError, ValueError)):
        q.enqueue_many([calls[0], (work, (object(),), {})])
    assert client.request_count == before


def test_parallel_publications_and_collectors(client):
    gate = Barrier(8)
    work = job()(lambda value: value)

    def publish(i):
        writer = S3Queue("b", client=client)
        gate.wait(timeout=10)
        ids = writer.enqueue_many([(work, (i,), {})] * 24)
        writer.sweep_arguments(dry_run=False)
        return ids

    with ThreadPoolExecutor(8) as pool:
        batches = list(pool.map(publish, range(8)))
    expected = {ident: i for i, ids in enumerate(batches) for ident in ids}
    assert len(expected) == 192
    q = S3Queue("b", client=client)
    assert q.sweep_arguments() == 0
    while claim := q.claim():
        assert deserialize(claim.arguments)[0] == [expected.pop(claim.id)]
        q.acknowledge(claim)
    assert not expected and not list(q.store.iter_keys(q._payloads))


def test_sweep_while_writer_is_between_puts(client):
    writer = S3Queue("b", client=client)
    cleaner = S3Queue("b", client=client)
    work = job()(lambda: None)
    staged, proceed = Event(), Event()
    swap = writer.store.swap

    def delay(*args, **kwargs):
        staged.set()
        assert proceed.wait(10)
        return swap(*args, **kwargs)

    with ThreadPoolExecutor(1) as pool, patch.object(writer.store, "swap", delay):
        result = pool.submit(writer.enqueue_many, [(work, (), {})] * 2)
        assert staged.wait(10)
        try:
            assert cleaner.sweep_arguments(dry_run=False) == 0 and cleaner.claim() is None
        finally:
            proceed.set()
        assert result.result() == [1, 2]
    assert cleaner.run_once() and cleaner.run_once()


def test_cron_acknowledgement_lost_then_restart(client):
    q = S3Queue("b", client=client)
    now = datetime(2026, 1, 1, 12, 1, 5, tzinfo=UTC)
    tasks = [RecurringTask("t", "* * * * *", job()(lambda: None))]
    swap = q.store.swap

    def lost(*args, **kwargs):
        assert swap(*args, **kwargs)
        raise TimeoutError

    with patch.object(q.store, "swap", lost), pytest.raises(TimeoutError):
        q.tick(tasks, now=now)
    replica = S3Queue("b", client=client)
    assert replica.run_once()
    assert replica.tick(tasks, now=now) == 0 and not replica.run_once()
    assert replica.tick(tasks, now=now + timedelta(minutes=1)) == 1
    assert replica.tick(tasks, now=now) == 0


@pytest.mark.parametrize("limit", [1, 2, 4])
def test_permits_across_replicas_and_retries(client, limit):
    q = S3Queue("b", client=client)
    work = job(concurrency={"to": limit})(lambda: None)
    q.enqueue_many([(work, (), {})] * 8)
    with ThreadPoolExecutor(8) as pool:
        active = [
            claim
            for claim in pool.map(lambda _: S3Queue("b", client=client).claim(), range(8))
            if claim
        ]
    assert len(active) == limit
    assert len({c.token for c in active}) == limit
    q.fail(active[0], retry_after=0)
    replacement = q.claim()
    assert replacement and q.claim() is None
    with pytest.raises(ObjectConflict):
        q.acknowledge(active[0])
    q.acknowledge(replacement)
    for claim in active[1:]:
        q.acknowledge(claim)


def test_stale_worker_cannot_replace_result(client):
    first = S3Queue("b", client=client, lease_seconds=1, keep_results=True)
    first.enqueue(job()(lambda: None))
    stale = first.claim()
    with patch("firm.queue.s3.now_utc", return_value=now_utc() + timedelta(seconds=2)):
        replica = S3Queue("b", client=client, keep_results=True)
        replica.acknowledge(replica.claim(), Decimal("12.34"))
        with pytest.raises(ObjectConflict):
            first.acknowledge(stale, "stale")
    assert first.result(1) == Decimal("12.34")
    assert not first.retry(1) and not first.discard(1)
    assert first.forget(1) and not first.forget(1)


@pytest.mark.parametrize("invalid", ["x" * 33000, object()])
def test_bad_result_is_a_failure(client, invalid):
    errors = []
    q = S3Queue("b", client=client, keep_results=True, on_error=errors.append)
    ident = q.enqueue(job()(lambda: invalid))
    assert q.run_once() and ident in q.failed() and errors
    assert not q.forget(ident)
    assert q.discard(ident)


def test_cli_worker_and_operations(client):
    runner = CliRunner()

    def invoke(*args):
        result = runner.invoke(main, ["s3", "--bucket", "b", *args])
        assert result.exit_code == 0, result.exception
        return result.output.strip()

    q = S3Queue("b", client=client)
    q.enqueue(job()(lambda: 42))
    with patch("boto3.client", return_value=client), patch.object(client, "close", create=True):
        invoke("pause")
        assert q.paused()
        invoke("resume")
        invoke("work", "--import", __name__, "--once", "--keep-results", "--sweep-interval", "60")
        assert invoke("result", "1") == "42"
        invoke("forget", "1", "--yes")
        assert invoke("sweep") == "0" and invoke("sweep", "--apply") == "0"


def test_dashboard_mixed_sources_and_access(client, tmp_path):
    from sqlalchemy import create_engine

    from firm.cache import schema

    url = f"sqlite:///{tmp_path}/mixed.db"
    engine = create_engine(url)
    schema.entries.metadata.create_all(engine)
    engine.dispose()
    q = S3Queue("b", client=client)
    cache = S3Cache("b", client=client)
    channels = S3Channel("b", client=client)
    work = job()(lambda: None)
    q.enqueue_many([(work, (), {})] * 52)
    for i in range(52):
        cache.set(str(i), "secret")
        channels.broadcast(str(i), "secret")
    dash = build_dashboard(database_url=url, queue_s3=q, cache_s3=cache, channel_s3=channels)
    app = DashboardApp(dash)
    protected = DashboardApp(dash, authenticator=BasicAuth("ops", password="test-password"))
    try:
        assert app.handle(UIRequest("GET", "/cache")).status == 200
        for part in ("queue", "cache", "channels"):
            path = "/s3/" + part
            assert protected.handle(UIRequest("GET", path)).status == 401
            query = ""
            for size in (25, 25, 2):
                response = app.handle(
                    UIRequest(
                        "GET",
                        path,
                        query=query,
                        prefix="/ops",
                        headers=Headers([("Cookie", "firm_theme=dark")]),
                    )
                )
                body = response.body.decode()
                assert response.status == 200 and body.count("<tr>") == size + 1
                assert 'data-theme="dark"' in body and 'href="/ops/cache"' in body
                assert "secret" not in body
                match = re.search(r'href="/ops' + path + r'\?(cursor=[a-f0-9]+)"', body)
                assert bool(match) == (size == 25)
                query = match[1] if match else ""
        for action in ("pause", "resume", "1/forget"):
            path = "/s3/queue/" + action
            assert protected.handle(UIRequest("POST", path)).status == 401
            headers = Headers([("Origin", "https://elsewhere.example"), ("Host", "localhost")])
            assert app.handle(UIRequest("POST", path, headers=headers)).status == 403
    finally:
        dash.close()
