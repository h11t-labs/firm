"""Regression cases for crash recovery, release guards and indexed cold reads."""

from __future__ import annotations

import json
from datetime import timedelta
from unittest.mock import patch

import pytest
from alembic import command
from sqlalchemy import create_engine

from firm._core.clock import now_utc
from firm._core.database import transaction
from firm.audit import AuditLog, schema
from firm.audit.archive import Archive, Archiver, sql_entry
from firm.audit.event_format import FIELDS
from firm.audit.object_store import ObjectConflict
from firm.audit.storage import StorageBusy
from firm.audit.storage.s3 import queries
from firm.audit.storage.s3.outbox import create_outbox, pending
from firm.audit.storage.s3.retention import PruneIntent
from firm.audit.storage.sql.archive import restore_sql
from tests.audit.conftest import MemoryS3, S3Error
from tests.audit.test_migration import _config
from tests.audit.test_s3_pruning import KEY, STREAM, _log, _record_old, _seal_old


def test_false_floor_cannot_delete_during_verify(object_client: MemoryS3) -> None:
    with _log(object_client, mac_key=KEY, grace=0) as log:
        log.record("preserve")
        assert log.sealer.run_once() == 1
        floor = {
            "kind": "floor",
            "from_id": None,
            "to_id": 1,
            "row_count": None,
            "rows_mac": None,
            "seal_mac": "0" * 64,
            "sealed_at": now_utc(),
            "key_id": log._seal_key.id,
        }
        log.storage.store.put(log.storage.layout.prune, PruneIntent(1, floor).encode())
        assert log.verify(full=True).outcome == "tampered"
        assert log.get(1)["action"] == "preserve"


def test_lost_lease_cannot_prune(object_client: MemoryS3) -> None:
    with _log(object_client) as first, _log(object_client) as second:
        _record_old(first, 1)
        with first.storage.claim() as stale:
            ids = stale.expired_ids(now_utc(), 100)
            stale.lease.release()
            with second.storage.claim(), pytest.raises(StorageBusy):
                stale.delete_rows(ids)
            assert first.get(1)


def test_policy_loss_blocks_both_backends(s3_log: AuditLog, archive: Archive) -> None:
    with AuditLog("sqlite://") as sql:
        for log in (sql, s3_log):
            Archiver(log, archive, stream=STREAM).enable()
            log.record("keep")
        with transaction(sql.engine) as conn:
            conn.execute(schema.archive_policy.delete())
        schema.create_all(sql.engine)
        s3_log.storage.store.delete_keys([s3_log.storage.layout.archive_policy])
        for log in (sql, s3_log):
            log.max_age = -1
            with pytest.raises(ValueError, match="policy"):
                log.retention.run_once()
            assert log.get(1)


def test_409_does_not_confirm_marker(s3_log: AuditLog, object_client: MemoryS3) -> None:
    original = object_client.put_object

    def conflict(**kwargs):
        if "/targets/" in kwargs["Key"]:
            raise S3Error("ConditionalRequestConflict")
        return original(**kwargs)

    event = s3_log.prepare("linked", subject=("Doc", 7))
    with patch.object(object_client, "put_object", conflict), pytest.raises(ObjectConflict):
        s3_log.write(event)
    assert not s3_log.history()
    s3_log.write(event)
    assert len(s3_log.history(subject=("Doc", 7))) == 1


def test_interrupted_prune_has_one_visibility_rule(s3_log: AuditLog) -> None:
    _record_old(s3_log, 1)
    s3_log.max_age = 3600
    with (
        patch("firm.audit.storage.s3.journal.Journal._empty", side_effect=TimeoutError),
        pytest.raises(TimeoutError),
    ):
        s3_log.retention.run_once()
    assert s3_log.get(1) is None
    assert not s3_log.history() and not s3_log.history(action="old.0")
    assert queries.audit_count(s3_log) == 0
    assert s3_log.retention.run_once() == 1


def test_compaction_fences_retries(s3_log: AuditLog, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 4)
    old = s3_log.prepare("old", created_at=now_utc() - timedelta(days=2))
    original = s3_log.write(old)
    journal = s3_log.storage.journal
    delayed, _ = journal._read(0)
    _record_old(s3_log, 7)
    s3_log.record("fresh")
    s3_log.max_age = 3600
    assert s3_log.retention.run_once() == 8
    assert s3_log.write(old) == original
    assert not s3_log.get(1)
    assert [row["id"] for row in s3_log.history()] == [9]
    assert not journal.replace(0, delayed, None)
    assert list(journal._numbers()) == [2]
    assert queries.audit_count(s3_log) == 1


def test_repair_only_equivalent_bytes(s3_log: AuditLog, object_client: MemoryS3) -> None:
    receipt = s3_log.record("same")
    bodies = object_client.objects["events", receipt.key]
    data = json.loads(bodies[-1])
    bodies.append(json.dumps(data, indent=2).encode())
    assert s3_log.storage.refresh_index() == 1
    assert s3_log.storage.refresh_index() == 0
    bodies.append(json.dumps(dict(data, action="forged")).encode())
    with pytest.raises(ObjectConflict):
        s3_log.storage.refresh_index()


def test_outbox_rejects_oversize_and_skips_legacy_failure(s3_log: AuditLog) -> None:
    engine = create_engine("sqlite://")
    create_outbox(engine)
    with (
        patch("firm.audit.storage.s3.outbox.MAX_OBJECT_BYTES", 50),
        pytest.raises(ValueError, match="size"),
        transaction(engine) as conn,
    ):
        s3_log.record("oversize", conn=conn)
    with transaction(engine) as conn:
        conn.execute(schema.s3_outbox.insert().values(stream=STREAM, entry_id="bad", body="{}"))
        s3_log.record("valid", conn=conn)
    with pytest.raises(ValueError, match="retained"):
        s3_log.flush_outbox(engine, limit=1)
    assert pending(engine, STREAM) == 1
    assert s3_log.get(1)["action"] == "valid"
    engine.dispose()


def test_restore_beyond_old_budgets(archive: Archive) -> None:
    receipts = []
    for batch in range(101):
        receipts.append(
            archive.publish(
                [
                    sql_entry(
                        STREAM,
                        {
                            **dict.fromkeys(FIELDS),
                            "id": i + 1,
                            "action": "sql",
                            "created_at": now_utc(),
                        },
                    )
                    for i in range(batch * 100, batch * 100 + 100)
                ]
            )
        )
    with AuditLog("sqlite://") as target:
        assert restore_sql(archive, [*reversed(receipts), receipts[0]], target) == 10100
        assert target.get(10100)["action"] == "sql"


def test_resume_s3_import(archive: Archive, s3_log: AuditLog, object_client: MemoryS3) -> None:
    receipt = archive.publish(
        [
            sql_entry(
                STREAM, {**dict.fromkeys(FIELDS), "id": i, "action": "sql", "created_at": now_utc()}
            )
            for i in range(1, 4)
        ]
    )
    from firm.audit.storage.s3.journal import Journal

    original = Journal.append

    def stall(self, prepared, *, restore_id):
        result = original(self, prepared, restore_id=restore_id)
        if restore_id == 2:
            raise TimeoutError
        return result

    with patch.object(Journal, "append", stall), pytest.raises(TimeoutError):
        archive.restore_s3(receipt, s3_log)
    with _log(object_client) as restarted:
        assert archive.restore_s3(receipt, restarted) == 3
        assert [row["id"] for row in restarted.history()] == [3, 2, 1]


def test_downgrade_preserves_pending_events(tmp_path, s3_log: AuditLog) -> None:
    url = f"sqlite:///{tmp_path / 'outbox.db'}"
    with AuditLog(url) as sql:
        with transaction(sql.engine) as conn:
            s3_log.record("pending", conn=conn)
        with pytest.raises(RuntimeError, match="unpublished"):
            command.downgrade(_config(url), "0004")
        assert pending(sql.engine, STREAM) == 1


def test_retention_across_seal_pages(
    object_client: MemoryS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("firm.audit.storage.s3.seals._SEAL_PAGE", 3)
    with _log(object_client, mac_key=KEY, grace=0, max_age=3600) as log:
        for _ in range(5):
            _record_old(log, 1)
            assert _seal_old(log) == 1
        assert log.verify(full=True).outcome == "ok"
        assert log.retention.run_once() == 5
        assert log.verify(full=True).outcome == "ok"


def test_rollover_at_257_keeps_keys_portable(s3_log, object_client):
    assert s3_log.storage.layout.root == f"firm-audit/logs/v1/{STREAM}/"
    for i in range(257):
        s3_log.record("view", correlation_id=f"request-{i // 4}")
    assert s3_log.get(257)["action"] == "view"
    assert [r["id"] for r in s3_log.history(correlation_id="request-63")] == [256, 255, 254, 253]
    assert all(len(key.rsplit("/", 1)[-1].encode()) <= 255 for _, key in object_client.objects)


def test_dashboard_checks_archived_content_without_reading_archive(s3_log, object_client, archive):
    receipt = s3_log.record("original")
    worker = Archiver(s3_log, archive)
    worker.enable()
    worker.run_once()
    assert "archived" not in queries.audit_detail(s3_log, 1)
    assert queries.audit_detail(s3_log, 1, include_archive=True)["archived"]
    versions = object_client.objects["events", receipt.key]
    versions.append(json.dumps({**json.loads(versions[-1]), "action": "replacement"}).encode())
    assert not queries.audit_detail(s3_log, 1, include_archive=True)["archived"]


def test_archive_filter_splits_closed_page_before_pagination(s3_log, archive, monkeypatch):
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 4)
    for i in range(13):
        s3_log.record("even" if i % 2 else "odd", references=[("Dossier", 7)])
    worker = Archiver(s3_log, archive)
    worker.enable()
    worker.run_once(batch_size=6)
    with queries.dashboard_snapshot(s3_log):
        for archived, ids in [(True, [6, 5, 4, 3, 2, 1]), (False, [13, 12, 11, 10, 9, 8, 7])]:
            for filters in [{}, {"action": "even"}, {"related_to": ("Dossier", 7)}]:
                expected = [n for n in ids if not filters.get("action") or n % 2 == 0]
                assert queries.audit_count(s3_log, archived=archived, **filters) == len(expected)
                rows = queries.audit_search(
                    s3_log, archived=archived, sort="id", offset=1, limit=3, **filters
                )
                assert [row["id"] for row in rows] == expected[1:4]


def test_log_id_is_the_archive_identity(object_client, archive):
    from firm.audit import S3Storage

    with pytest.raises(ValueError, match="requires a log_id"):
        S3Storage("events", client=object_client)
    with pytest.raises(ValueError, match="not both"):
        S3Storage("events", log_id=STREAM, stream=STREAM, client=object_client)
    storage = S3Storage("events", log_id=STREAM, prefix="tenant", client=object_client)
    with AuditLog(storage=storage) as log:
        event = log.record("created")
        assert event and event.key.startswith(f"tenant/logs/v1/{STREAM}/events/")
        assert storage.stream == storage.log_id == STREAM
        worker = Archiver(log, archive)
        worker.enable()
        receipt = worker.run_once()
        assert receipt and receipt.key.startswith("firm-audit/archives/v1/")
        assert archive.read(receipt)[0]["stream"] == STREAM
    with AuditLog(
        storage=S3Storage("events", stream=STREAM, prefix="tenant", client=object_client)
    ) as legacy:
        assert legacy.get(1)["action"] == "created"
