"""Crash and race tests at durable journal, relay and archive boundaries."""

from __future__ import annotations

import gzip
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import create_engine

from firm._core.clock import now_utc
from firm.audit import AuditLog, S3Storage
from firm.audit.archive import Archiver
from firm.audit.event_format import canonical
from firm.audit.object_store import ObjectConflict
from firm.audit.storage.s3.outbox import create_outbox, pending


def test_relay_cannot_remove_a_reused_sqlite_id(s3_log, monkeypatch):
    engine = create_engine("sqlite://")
    create_outbox(engine)
    with engine.begin() as conn:
        s3_log.record("first", conn=conn)
    original = s3_log.write

    def interleave(prepared):
        # Both relays have read the first row. The second relay completes first.
        monkeypatch.setattr(s3_log, "write", original)
        assert s3_log.flush_outbox(engine) == 1
        with engine.begin() as conn:
            s3_log.record("second", conn=conn)
        return original(prepared)

    monkeypatch.setattr(s3_log, "write", interleave)
    assert s3_log.flush_outbox(engine) == 0
    assert pending(engine, s3_log.storage.stream) == 1
    assert s3_log.flush_outbox(engine) == 1
    assert [row["action"] for row in s3_log.history()] == ["second", "first"]
    engine.dispose()


@pytest.mark.parametrize("when", ["before", "after"])
@pytest.mark.parametrize(
    "boundary",
    [
        "/pending/",
        "/members/",
        "/input.json",
        "/data.jsonl.gz",
        "/manifest.json",
        "/archive-ledger/batches/",
        "/acked/",
        "delete-pending",
    ],
)
def test_archive_restarts_at_each_write_boundary(
    s3_log, object_client, archive, monkeypatch, boundary, when
):
    worker = Archiver(s3_log, archive)
    worker.enable()
    for i in range(3):
        s3_log.record(f"event.{i}")
    s3_log.max_age = -1
    deleting = boundary == "delete-pending"
    operation = "delete_objects" if deleting else "put_object"
    original = getattr(object_client, operation)
    crashed = False

    class PowerLoss(BaseException):
        pass

    def interrupt(**kwargs):
        nonlocal crashed
        key = kwargs["Delete"]["Objects"][0]["Key"] if deleting else kwargs["Key"]
        if not crashed and ("/pending/" if deleting else boundary) in key:
            crashed = True
            if when == "after":
                original(**kwargs)
            raise PowerLoss
        return original(**kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(object_client, operation, interrupt)
        with pytest.raises(PowerLoss):
            worker.run_once()
    assert crashed
    with AuditLog(
        storage=S3Storage("events", stream=s3_log.storage.stream, client=object_client)
    ) as restarted:
        recovery = Archiver(restarted, archive)
        recovery.run_once()
        assert recovery.run_once() is None
        assert recovery.status() == {"events": 3, "unarchived": 0, "pending_batches": 0}
        assert len(list(archive.read_all())) == 3
        restarted.max_age = -1
        assert restarted.retention.run_once() == 3


def test_delayed_writer_cannot_fill_a_sealed_range(s3_log, object_client, monkeypatch):
    from firm.audit.storage.s3.journal import Journal

    with AuditLog(
        storage=S3Storage("events", stream=s3_log.storage.stream, client=object_client),
        mac_key="signed-audit-event-fixture-key-0123456789",
        grace=0,
    ) as log:
        replace = Journal.replace

        def race(self, number, refs, tag):
            monkeypatch.setattr(Journal, "replace", replace)
            assert not log.history()
            log.record("later")
            assert log.sealer.run_once() == 1
            return replace(self, number, refs, tag)

        monkeypatch.setattr(Journal, "replace", race)
        log.record("early")
        assert [r["action"] for r in log.history()] == ["early", "later"]
        assert log.sealer.run_once() == 1
        assert log.verify(full=True).outcome == "ok"


def test_concurrent_discovery_and_late_arrival_after_prune(s3_log, monkeypatch):
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 3)
    delayed = s3_log.prepare("delayed", created_at=now_utc() - timedelta(days=1))
    for i in range(13):
        s3_log.record(str(i))
    with ThreadPoolExecutor(max_workers=6) as pool:
        pages = list(pool.map(lambda _: s3_log.history(), range(12)))
    assert all(page == pages[0] for page in pages)
    assert [row["id"] for row in pages[0]] == list(range(13, 0, -1))
    s3_log.max_age = -1
    assert s3_log.retention.run_once() == 13
    s3_log.write(delayed)
    assert s3_log.history()[0]["id"] == 14


def test_archive_reuses_another_gzip_encoding(s3_log, archive, object_client):
    s3_log.record("portable")
    batch_id = str(uuid4())
    receipt = archive.export_s3(s3_log, batch_id=batch_id)
    key = receipt.key.replace("manifest.json", "data.jsonl.gz")
    versions = object_client.objects["archives", key]
    versions[0] = gzip.compress(gzip.decompress(versions[0]), mtime=123)
    object_client.objects["archives", receipt.key].append(None)
    resumed = archive.resume(batch_id)
    assert archive.read(resumed)[0]["event"]["action"] == "portable"
    versions[0] = gzip.compress(b"another payload")
    with pytest.raises(ObjectConflict):
        archive.resume(batch_id)


@pytest.mark.parametrize("field", ["min_created_at", "max_created_at"])
def test_manifest_time_bounds_must_match_by_key(s3_log, archive, object_client, field):
    s3_log.record("one")
    receipt = archive.export_s3(s3_log, batch_id=str(uuid4()))
    versions = object_client.objects["archives", receipt.key]
    versions.append(canonical({**json.loads(versions[-1]), field: "1999-01-01T00:00:00"}))
    with pytest.raises(ObjectConflict, match="time range"):
        archive.read(receipt.key)


def test_native_s3_restore_preserves_import_identity(audit, s3_log, archive, object_client):
    audit.record("native")
    source = archive.export_sql(audit, stream=str(uuid4()), batch_id=str(uuid4()))
    archive.restore_s3(source, s3_log)
    origin = s3_log.import_provenance(1)
    assert origin["source"] == "sql"
    copy = archive.export_s3(s3_log, batch_id=str(uuid4()))
    with AuditLog(
        storage=S3Storage("copy", stream=s3_log.storage.stream, client=object_client)
    ) as target:
        archive.restore_s3(copy, target)
        assert target.import_provenance(1) == origin


@pytest.mark.parametrize("after", [False, True])
def test_interrupted_page_publication(s3_log, object_client, monkeypatch, after):
    from firm.audit import UnknownEventOutcome

    prepared = s3_log.prepare("once")
    put = object_client.put_object

    def fail(**kwargs):
        if "/batches/" in kwargs["Key"]:
            if after:
                put(**kwargs)
            raise TimeoutError
        return put(**kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(object_client, "put_object", fail)
        with pytest.raises(UnknownEventOutcome):
            s3_log.write(prepared)
    with AuditLog(
        storage=S3Storage("events", stream=s3_log.storage.stream, client=object_client)
    ) as restarted:
        assert len(restarted.history()) == int(after)
        restarted.write(prepared)
        assert [r["id"] for r in restarted.history()] == [1]


def test_index_rebuild_and_verification_ignore_cached_payloads(object_client):
    with AuditLog(
        storage=S3Storage("events", stream=str(uuid4()), client=object_client),
        mac_key="signed-audit-event-fixture-key-0123456789",
        grace=0,
    ) as log:
        receipt = log.record("original")
        assert log.sealer.run_once() == 1
        rows = log.history(action="original")
        assert log.storage.refresh_index() == 0
        assert rows and log.history(action="original") == rows
        bodies = object_client.objects["events", receipt.key]
        bodies.append(canonical({**json.loads(bodies[-1]), "action": "changed"}))
        assert log.verify(full=True).outcome == "tampered"


def test_invalid_floor_intent_cannot_expand_deletion(s3_log):
    s3_log.record("keep")
    storage = s3_log.storage
    storage.store.put(
        storage.layout.prune, canonical({"through": 4, "floor": {"kind": "floor", "to_id": 1}})
    )
    with pytest.raises(ValueError, match="inconsistent"), storage.claim():
        pass
    assert s3_log.history()[0]["action"] == "keep"
