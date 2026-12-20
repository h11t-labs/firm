"""Opt-in real S3-compatible service tests, using an isolated prefix in a test bucket."""

from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest

from firm._core.clock import now_utc
from firm.audit import AuditLog, S3Storage
from firm.audit.archive import Archive
from firm.audit.event_format import canonical
from firm.audit.object_store import ObjectStore
from firm.audit.storage import StorageBusy

KEY = "live-provider-row-and-seal-key-0123456789abc"
STREAM = str(UUID(int=1))


@pytest.fixture
def live():
    bucket = os.getenv("FIRM_TEST_S3_BUCKET")
    # CI's live job sets this so a misconfiguration fails the run instead of skipping it green.
    required = bool(os.getenv("FIRM_TEST_S3_REQUIRED"))
    if not bucket:
        message = "set FIRM_TEST_S3_BUCKET and SDK credentials for real provider tests"
        if required:
            pytest.fail(message)
        pytest.skip(message)
    if required:
        import boto3
    else:
        boto3 = pytest.importorskip("boto3")
    client = boto3.client(
        "s3",
        endpoint_url=os.getenv("FIRM_TEST_S3_ENDPOINT"),
        region_name=os.getenv("AWS_REGION", "us-east-1"),
    )
    prefix = "firm-integration/" + str(uuid4())
    logs: list[AuditLog] = []

    def make(**kwargs) -> AuditLog:
        storage_options = {
            name: kwargs.pop(name)
            for name in ("workers", "lease_ttl", "lease_wait")
            if name in kwargs
        }
        log = AuditLog(
            storage=S3Storage(
                bucket, stream=STREAM, prefix=prefix, client=client, **storage_options
            ),
            **kwargs,
        )
        logs.append(log)
        return log

    archive = Archive(ObjectStore(bucket, prefix=prefix + "/cold", client=client))
    try:
        yield make, archive, client, bucket
    finally:
        for log in logs:
            log._stop_maintenance()
            log.storage.close()
        # Delete only this fixture's objects/versions, never the supplied bucket.
        for page in client.get_paginator("list_object_versions").paginate(
            Bucket=bucket, Prefix=prefix
        ):
            objects = [
                {"Key": obj["Key"], "VersionId": obj["VersionId"]}
                for obj in page.get("Versions", []) + page.get("DeleteMarkers", [])
            ]
            if objects:
                client.delete_objects(Bucket=bucket, Delete={"Objects": objects})
        client.close()


def test_live_concurrent_writers_and_retries(live):
    make, *_ = live
    log = make()
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda i: log.record("parallel", data={"i": i}), range(24)))
    prepared = log.prepare("retried", subject=("Invoice", 42))
    with ThreadPoolExecutor(max_workers=4) as pool:
        receipts = set(pool.map(lambda _: log.write(prepared), range(4)))
    assert len(receipts) == 1
    assert sorted(e["id"] for e in log.history(limit=100)) == list(range(1, 26))
    assert [e["action"] for e in log.history(subject=("Invoice", 42))] == ["retried"]


def test_live_refresh_index_across_clients(live):
    make, *_ = live
    writer = make()
    writer.record("linked", references=[("Dossier", 7)])
    assert writer.storage.refresh_index() == 0
    reader = make()
    with patch.object(reader.storage, "iter_events", wraps=reader.storage.iter_events) as reads:
        assert reader.history(related_to=("Dossier", 7))[0]["action"] == "linked"
        assert [len(call.args[0]) for call in reads.call_args_list if call.args[0]] == [1]
    writer.record("other")
    assert writer.storage.refresh_index() == 0
    assert reader.history(action="other")[0]["action"] == "other"


def test_live_sealer_reuses_records_and_prune_accepts_changed_bytes(live):
    make, _, client, bucket = live
    log = make(mac_key=KEY, grace=0.0, max_age=1800)
    receipts = [
        log.write(log.prepare("old", created_at=now_utc() - timedelta(hours=2))) for _ in range(3)
    ]
    with patch("firm.audit.sealing.now_utc", lambda: now_utc() - timedelta(hours=1)):
        assert log.sealer.run_once() == 3
    assert log.sealer.run_once() == 0
    # The provider's LIST and GET have to agree on ETags, or every poll reads every seal again.
    with patch.object(log.storage, "fetch_tagged", wraps=log.storage.fetch_tagged) as reads:
        assert log.sealer.run_once() == 0
        assert reads.call_args_list and not any(call.args[0] for call in reads.call_args_list)
    body = json.loads(log.storage.store.read(receipts[1].key)[0])
    client.put_object(Bucket=bucket, Key=receipts[1].key, Body=json.dumps(body, indent=2).encode())
    assert log.verify(full=True).outcome == "ok"
    assert log.retention.run_once() == 3
    assert log.history() == []
    assert log.verify(full=True).tampered_count == 0


def test_live_seal_verify_tamper_and_lease(live):
    make, _, client, bucket = live
    log = make(mac_key=KEY, grace=0.0, seal_batch_size=3)
    with patch("firm.audit.events.now_utc", lambda: now_utc() - timedelta(hours=1)):
        for index in range(5):
            log.record(f"event.{index}")
    assert log.sealer.run_once() == 5
    assert log.verify(full=True).outcome == "ok"
    contender = make(mac_key=KEY, lease_wait=0.5)
    with log.storage.claim(), pytest.raises(StorageBusy):
        contender.storage.claim().__enter__()
    key = next(log.storage.store.iter_keys(log.storage.layout.events))
    row = json.loads(log.storage.store.read(key)[0])
    client.put_object(Bucket=bucket, Key=key, Body=canonical({**row, "action": "forged"}))
    assert log.verify(full=True).outcome == "tampered"


def test_live_export_restore_and_sql_outbox(live, tmp_path):
    from sqlalchemy import create_engine

    make, archive, *_ = live
    log = make(mac_key=KEY)
    engine = create_engine(f"sqlite:///{tmp_path / 'app.db'}")
    from firm.audit.s3_outbox import create_outbox

    create_outbox(engine)
    with engine.begin() as conn:
        log.record("staged", conn=conn)
    log.record("direct")
    assert log.flush_outbox(engine) == 1
    receipt = archive.export_s3(log, batch_id=str(uuid4()))
    assert len(archive.read(receipt)) == 2
    target = AuditLog(
        storage=S3Storage(
            log.storage.store.bucket,
            stream=STREAM,
            prefix=log.storage.store.prefix + "restore",
            client=log.storage.store.client,
        ),
        mac_key=KEY,
    )
    try:
        assert archive.restore_s3(receipt, target) == 2
        assert target.history() == log.history()
        assert target.verify(full=True).outcome in {"ok", "warning"}
    finally:
        target._stop_maintenance()
        target.storage.close()


def test_process_death_after_put_converges_on_retry(live, tmp_path):
    import subprocess
    import sys

    make, *_ = live
    log = make()
    prepared = log.prepare("survives-process-loss")
    path = tmp_path / "request-state.json"
    path.write_text(json.dumps({"body": prepared.body}))
    config = {
        "bucket": log.storage.store.bucket,
        "stream": log.storage.stream,
        "prefix": log.storage.store.prefix,
        "endpoint_url": os.getenv("FIRM_TEST_S3_ENDPOINT"),
    }
    env = {
        **os.environ,
        "FIRM_S3_PROCESS_CONFIG": json.dumps(config),
        "FIRM_S3_PROCESS_EVENTFILE": str(path),
    }
    script = """
import json, os
from pathlib import Path
from firm.audit import AuditLog, S3Storage, PreparedEvent
log = AuditLog(storage=S3Storage(**json.loads(os.environ["FIRM_S3_PROCESS_CONFIG"])))
event = PreparedEvent(**json.loads(Path(os.environ["FIRM_S3_PROCESS_EVENTFILE"]).read_text()))
if os.getenv("FIRM_S3_CRASH_AFTER_PUT"):
    log.write(event)
    os._exit(17)
receipt = log.write(event)
print(json.dumps(receipt.key))
log.close()
"""
    failed = subprocess.run(  # noqa: S603 - fixed interpreter/script, no shell
        [sys.executable, "-c", script],
        env={**env, "FIRM_S3_CRASH_AFTER_PUT": "1"},
        capture_output=True,
        timeout=60,
    )
    assert failed.returncode == 17
    with ThreadPoolExecutor(max_workers=2) as pool:
        completed = list(
            pool.map(
                lambda _: subprocess.run(  # noqa: S603 - fixed interpreter/script, no shell
                    [sys.executable, "-c", script],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=60,
                ),
                range(2),
            )
        )
    assert all(p.returncode == 0 for p in completed), [p.stderr for p in completed]
    assert completed[0].stdout == completed[1].stdout
    assert [e["action"] for e in log.history()] == ["survives-process-loss"]


def test_live_archive_guard_and_late_event_after_floor(live):
    """Late publication must never put an earlier ULID below the retired boundary."""
    from firm.audit.archive import Archiver

    make, archive, *_ = live
    log = make(mac_key=KEY, grace=0.0, max_age=3600.0)
    old = now_utc() - timedelta(hours=4)
    delayed = log.prepare("delayed", created_at=old)
    log.write(log.prepare("published", created_at=old))
    with patch("firm.audit.sealing.now_utc", lambda: now_utc() - timedelta(hours=2)):
        assert log.sealer.run_once() == 1
    worker = Archiver(log, archive)
    worker.enable()
    assert log.retention.run_once() == 0
    receipt = worker.run_once()
    assert archive.read(receipt)[0]["original_id"] == 1
    assert log.retention.run_once() == 1
    log.write(delayed)
    assert log.history()[0]["id"] == 2
    assert log.sealer.run_once() == 1
    assert log.verify(full=True).outcome == "ok"


def test_live_page_rollover_readonly_and_compaction(live, monkeypatch):
    make, _, client, _ = live
    from firm.audit.storage.s3 import queries

    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 4)
    log = make(max_age=3600)
    old = log.prepare(
        "old", created_at=now_utc() - timedelta(days=2), references=[("Dossier", "1")]
    )
    receipt = log.write(old)
    for i in range(7):
        log.write(
            log.prepare("other", created_at=now_utc() - timedelta(days=2), subject=("Doc", i))
        )
    log.record("fresh")
    reader = make()
    with (
        patch.object(client, "put_object", side_effect=AssertionError("write during read")),
        queries.dashboard_snapshot(reader),
    ):
        assert queries.audit_count(reader) == 9
        assert queries.audit_count(reader, related_to=("Dossier", "1")) == 1
        assert queries.audit_search(reader, related_to=("Dossier", "1"))[0]["id"] == 1
        assert reader.history(subject=("Doc", "3"))[0]["id"] == 5
    assert log.retention.run_once() == 8
    assert log.write(old) == receipt
    assert log.get(receipt) is None
    assert queries.audit_stats(make())["events"] == 1
    assert [row["id"] for row in make().history()] == [9]


def test_live_rollover_repeated_targets(live, monkeypatch):
    make, *_ = live
    from firm.audit.storage.s3 import queries

    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 10)
    log = make()
    for i in range(10):
        log.record("view", subject=("Document", 7), correlation_id=str(i // 4))
    log.record("next")
    reader = make()
    assert reader.get(11)["action"] == "next"
    assert [r["id"] for r in reader.history(correlation_id="0")] == [4, 3, 2, 1]
    assert queries.audit_count(reader, subject=("Document", 7)) == 10
    assert len(queries.audit_search(reader, subject=("Document", 7))) == 10


def test_live_s3_backends(live):
    """Use the same isolated bucket prefix and live conditional writes as the audit suite."""
    from threading import Event

    from firm.cache import S3Cache
    from firm.channel import S3Channel
    from firm.queue import S3Queue, job

    _, archive, client, bucket = live
    options = {"client": client, "prefix": archive.store.prefix + "adapters"}
    ready = Event()
    seen = []

    @job()
    def report(value):
        seen.append(value)

    with (
        S3Cache(bucket, **options) as cache,
        S3Channel(bucket, polling_interval=0.1, **options) as listener,
        S3Channel(bucket, **options) as sender,
        S3Queue(bucket, **options) as queue,
        S3Queue(bucket, **options) as worker,
        ThreadPoolExecutor(4) as pool,
    ):
        assert sorted(pool.map(lambda _: cache.increment("n"), range(8))) == list(range(1, 9))
        assert cache.delete("n") and not cache.exist("n")
        listener.subscribe("test", lambda data: ready.set() if data == b"ok" else None)
        sender.broadcast("test", "ok")
        assert ready.wait(10)
        queue.enqueue(report, 42)
        assert sum(pool.map(lambda _: worker.run_once(), range(4))) == 1
        assert seen == [42]


def test_live_queue_operations(live):
    """Use actual conditional writes for scheduling, permits and completion."""
    from firm.queue import S3Queue, job
    from firm.queue.scheduler import RecurringTask
    from firm.ui import build_dashboard
    from firm.ui.app import DashboardApp, UIRequest

    _, archive, client, bucket = live
    options = {
        "client": client,
        "prefix": archive.store.prefix + "operations",
        "keep_results": True,
    }

    @job(concurrency={"group": "reports", "to": 1})
    async def report(n):
        return n * 2

    task = RecurringTask("daily", "0 0 * * *", report, args=(21,))
    instant = now_utc()
    with (
        S3Queue(bucket, **options) as first,
        S3Queue(bucket, **options) as second,
        ThreadPoolExecutor(2) as pool,
    ):
        assert sum(pool.map(lambda q: q.tick([task], now=instant), [first, second])) == 1
        assert first.enqueue_many([(report, (1,), {}), (report, (2,), {})]) == [2, 3]
        first.set_paused(True)
        assert not second.run_once()
        second.set_paused(False)
        claim = first.claim()
        assert claim.id == 1 and second.claim() is None
        first.renew(claim)
        first.acknowledge(claim, 42)
        assert second.run_once() and first.run_once()
        assert [second.result(i) for i in (1, 2, 3)] == [42, 2, 4]
        assert second.sweep_arguments() == 0 and not second.tick([task], now=instant)
        app = DashboardApp(build_dashboard(queue_s3=second))
        response = app.handle(UIRequest("GET", "/s3/queue"))
        assert response.status == 200 and response.body.count(b"Forget result") == 3
        assert first.forget(1) and not second.forget(1)
