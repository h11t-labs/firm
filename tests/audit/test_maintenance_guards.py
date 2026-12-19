"""Cross-operation regressions for maintenance, outbox delivery and archive reads."""

import json
from unittest.mock import patch
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, select

from firm.audit import AuditLog, S3Storage, schema
from firm.audit import queries as sql
from firm.audit.archive import Archiver
from firm.audit.cli import main
from firm.audit.event_format import canonical
from firm.audit.object_store import ObjectConflict
from firm.audit.storage.s3 import queries
from firm.audit.storage.s3.journal import EventRef, Journal
from firm.audit.storage.s3.outbox import create_outbox, pending
from tests.audit.test_s3_parity import Kind
from tests.audit.test_s3_pruning import KEY, STREAM, _log, _record_old
from tests.audit.test_storage_cli import _archive_cli


def test_unfinished_marker_cannot_delete_a_neighbour(s3_log):
    _record_old(s3_log, 1)
    receipt = s3_log.record("keep")
    storage = s3_log.storage
    page, tag = storage.journal._read(0)
    page[1] = EventRef(2, page[1].entry_id, None, page[1].version, [])
    assert storage.journal.replace(0, page, tag)
    storage.refresh_index()
    assert storage.store.read(receipt.key)[0]
    s3_log.max_age = 3600
    assert s3_log.retention.run_once() == 1
    assert storage.store.read(receipt.key)[0]


def test_interrupted_prune_rechecks_archive_policy(s3_log, archive):
    keys = _record_old(s3_log, 3)
    s3_log.record("keep")
    s3_log.max_age = 3600
    with patch.object(Journal, "_empty", side_effect=TimeoutError), pytest.raises(TimeoutError):
        s3_log.retention.run_once()
    s3_log.max_age = None
    assert s3_log.get(1)
    assert queries.audit_count(s3_log) == len(s3_log.history()) == 4
    s3_log.max_age = 3600
    worker = Archiver(s3_log, archive)
    worker.enable()
    assert s3_log.retention.run_once() == 0
    assert s3_log.retention.last_blocked_unarchived == 3
    assert all(s3_log.storage.store.read(key)[0] for key in keys)
    assert s3_log.storage.archive_status()["unarchived"] == 4
    assert len(archive.read(worker.run_once())) == 4
    assert s3_log.retention.run_once() == 3
    assert [r["id"] for r in s3_log.history()] == [4]


@pytest.mark.parametrize("missing_activation", [False, True])
def test_activation_wins_after_plain_probe(object_client, s3_log, missing_activation):
    with _log(object_client, mac_key=KEY, grace=0) as signer:
        _record_old(signer, 1)
        s3_log.max_age = 3600

        def stale_probe():
            assert signer.sealer.run_once() == 1
            if missing_activation:
                storage = signer.storage
                storage.store.delete_keys([storage.layout.seal("activation", None, 0)])
            return False

        with patch.object(s3_log.retention, "_sealing_active", stale_probe):
            assert s3_log.retention.run_once() == 0
        if not missing_activation:
            assert signer.verify(full=True).outcome == "ok"
        assert signer.get(1)


def test_sparse_restore_with_retired_pages(s3_log, archive, object_client, monkeypatch):
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 2)
    _record_old(s3_log, 8)
    s3_log.record("keep")
    entries = archive.read(archive.export_s3(s3_log, batch_id=str(uuid4())))
    receipt = archive.publish([entries[i] for i in [3, 7, 8]])
    storage = S3Storage("copy", STREAM, client=object_client)
    with AuditLog(storage=storage, max_age=3600) as copy:
        assert archive.restore_s3(receipt, copy) == 3
        assert copy.retention.run_once() == 2
        assert list(storage.journal._numbers()) == [4]
        assert [row["id"] for row in copy.history()] == [9]
        marker = storage.layout.root + "restore-gaps/3-1"
        storage.store.delete_keys([marker])
        with pytest.raises(ObjectConflict, match="discontinuous"):
            list(storage.journal._numbers())


@pytest.mark.parametrize(
    "change", [{"bucket": "other"}, {"prefix": "other"}, {"endpoint_url": "https://other.invalid"}]
)
def test_relay_scopes_by_destination(s3_log, object_client, change):
    engine = create_engine("sqlite://")
    create_outbox(engine)
    storage = S3Storage(
        change.get("bucket", "events"),
        STREAM,
        client=object_client,
        prefix=change.get("prefix", "firm-audit"),
        endpoint_url=change.get("endpoint_url"),
    )
    with AuditLog(storage=storage) as other:
        with engine.begin() as conn:
            s3_log.record("first", conn=conn)
            other.record("second", conn=conn)
        assert other.flush_outbox(engine) == 1
        assert pending(engine, STREAM, destination=s3_log.storage.outbox_destination) == 1
        with engine.connect() as conn:
            assert json.loads(conn.scalar(select(schema.s3_outbox.c.body)))["action"] == "first"
        assert s3_log.flush_outbox(engine) == 1
    engine.dispose()


def test_malformed_bound_rows_do_not_starve_valid_rows(s3_log):
    engine = create_engine("sqlite://")
    create_outbox(engine)
    with engine.begin() as conn:
        for bad in [{"created_at": None}, {"data": {}}, {"context": "{"}, {"entry_id": "another"}]:
            prepared = s3_log.prepare("broken")
            body = canonical({**json.loads(prepared.body), **bad}).decode()
            conn.execute(
                schema.s3_outbox.insert().values(
                    stream=STREAM,
                    destination=s3_log.storage.outbox_destination,
                    entry_id=prepared.entry_id,
                    body=body,
                )
            )
        s3_log.record("valid", conn=conn)
    with pytest.raises(ValueError, match="retained"):
        s3_log.flush_outbox(engine, limit=1)
    assert pending(engine, STREAM) == 4
    assert [r["action"] for r in s3_log.history()] == ["valid"]
    engine.dispose()


def test_archive_splits_before_reserving(s3_log, archive, monkeypatch):
    monkeypatch.setattr("firm.audit.storage.models.MAX_BATCH_BYTES", 2000)
    for _ in range(2):
        s3_log.record("large", data={"value": "x" * 800})
    worker = Archiver(s3_log, archive)
    worker.enable()
    for ident in (1, 2):
        assert [e["original_id"] for e in archive.read(worker.run_once())] == [ident]
    assert worker.run_once() is None


def test_filters_check_live_content_and_enum_values(s3_log, audit, archive):
    for log in (s3_log, audit):
        receipt = log.record(Kind.PAID, correlation_id=Kind.REQUEST)
        worker = Archiver(log, archive, stream=STREAM)
        worker.enable()
        worker.run_once()
        if log is s3_log:
            assert queries.audit_count(log, action=Kind.PAID, correlation_id=Kind.REQUEST) == 1
            store = log.storage.store
            data, tag = store.read_tagged(receipt.key)
            assert store.swap(
                receipt.key, canonical({**json.loads(data), "actor_label": "changed"}), etag=tag
            )
            assert queries.audit_count(log, archived=True) == 0
            assert (
                queries.audit_search(log, archived=False, include_archive=True)[0]["archived"]
                is False
            )
        else:
            with log.engine.begin() as conn:
                conn.execute(schema.audit_events.update().values(actor_label="changed"))
                assert sql.audit_count(conn, archived=True) == 0
                assert (
                    sql.audit_search(conn, archived=False, include_archive=True)[0]["archived"]
                    is False
                )


def test_cli_batch_and_stats_do_not_scan_payloads(s3_log, object_client, monkeypatch):
    runner, base = _archive_cli(object_client, monkeypatch)
    s3_log.record("one")
    with (
        patch.object(S3Storage, "archive_status", side_effect=AssertionError),
        patch.object(Journal, "entries", side_effect=AssertionError),
    ):
        result = runner.invoke(
            main,
            [
                *base,
                "run-s3",
                "--source-bucket",
                "events",
                "--stream",
                STREAM,
                "--enable-prune-guard",
            ],
        )
        assert result.exit_code == 0, result.exception
        assert json.loads(result.output)["status"] is None
        assert s3_log.storage.count_events() == 1


def test_migration_leaves_unbound_rows_for_repair(tmp_path, s3_log):
    from alembic import command

    from tests.audit.test_migration import _config

    url = f"sqlite:///{tmp_path / 'old.db'}"
    command.upgrade(_config(url), "0005")
    engine = create_engine(url)
    old = s3_log.prepare("legacy")
    with engine.begin() as conn:
        conn.execute(
            schema.s3_outbox.insert().values(stream=STREAM, entry_id=old.entry_id, body=old.body)
        )
    command.upgrade(_config(url), "head")
    with pytest.raises(ValueError, match="retained"):
        s3_log.flush_outbox(engine)
    assert not s3_log.history()
    assert pending(engine, STREAM) == 1
    with pytest.raises(RuntimeError, match="unpublished"):
        command.downgrade(_config(url), "0005")
    engine.dispose()


def test_retry_before_archive_migrations(tmp_path):
    from alembic import command

    from tests.audit.test_migration import _config

    url = f"sqlite:///{tmp_path / 'references.db'}"
    command.upgrade(_config(url), "0003")
    with AuditLog(url, create_schema=False) as log:
        event = log.prepare("one")
        assert log.write(event) == log.write(event)
        assert log.import_provenance(1) is None
        with pytest.raises(ValueError, match="Upgrade"):
            log.write(
                log.prepare(
                    "other", provenance={"source": "s3", "stream": STREAM, "identity": "external"}
                )
            )
        assert len(log.history()) == 1


def test_endpoint_identity_preserves_routing(object_client):
    def identity(endpoint):
        storage = S3Storage("events", STREAM, client=object_client, endpoint_url=endpoint)
        with AuditLog(storage=storage):
            return storage.store.identity, storage.outbox_destination

    base = identity("https://store.example/A")
    assert base == identity("HTTPS://STORE.EXAMPLE:443/A/")
    for endpoint in (
        "https://store.example/a",
        "https://store.example:444/A",
        "http://store.example/A",
    ):
        assert all(a != b for a, b in zip(base, identity(endpoint), strict=True))


def test_archive_filter_reads_only_displayed_bodies(s3_log, archive, object_client, monkeypatch):
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 8)
    for _ in range(32):
        s3_log.record("one")
    worker = Archiver(s3_log, archive)
    worker.enable()
    for archived in (0, 20, 32):
        if archived:
            worker.run_once(batch_size=20)
        with (
            _log(object_client) as cold,
            patch.object(object_client, "get_object", wraps=object_client.get_object) as reads,
        ):
            assert queries.audit_count(cold, archived=False) == 32 - archived
            assert cold.storage.archive_status()["unarchived"] == 32 - archived
            rows = queries.audit_search(cold, archived=False, limit=5)
            assert len(rows) == min(5, 32 - archived)
            assert sum("/events/" in c.kwargs["Key"] for c in reads.call_args_list) == len(rows)


def test_sql_archive_filter_only_rechecks_changed_members(audit, archive):
    from firm.audit.storage.sql import archive as ledger

    for _ in range(16):
        audit.record("one")
    worker = Archiver(audit, archive, stream=STREAM)
    worker.enable()
    worker.run_once(batch_size=3)
    with (
        audit.engine.connect() as conn,
        patch.object(ledger, "entry_for", wraps=ledger.entry_for) as check,
    ):
        assert sql.audit_count(conn, archived=False) == 13
        assert check.call_count == 0
        assert [r["id"] for r in sql.audit_search(conn, archived=False, sort="id", offset=11)] == [
            5,
            4,
        ]
        assert check.call_count == 0
        events = schema.audit_events
        conn.execute(events.update().where(events.c.id == 1).values(actor_label="changed"))
        assert sql.audit_count(conn, archived=False) == 14
        assert check.call_count == 1
        conn.execute(events.update().where(events.c.id == 1).values(actor_label=None))
        assert sql.audit_count(conn, archived=False) == 13


def test_archive_index_upgrade_checks_existing_members_and_downgrade(tmp_path, archive):
    from alembic import command

    from tests.audit.test_migration import _config

    url = f"sqlite:///{tmp_path / 'ledger.db'}"
    command.upgrade(_config(url), "0006")
    with AuditLog(url, create_schema=False) as log:
        log.record("first")
        log.record("second")
        worker = Archiver(log, archive, stream=STREAM)
        worker.enable()
        worker.run_once()
        events = schema.audit_events
        with log.engine.begin() as conn:
            conn.execute(events.update().where(events.c.id == 1).values(action="changed"))
            assert sql.audit_count(conn, archived=False) == 1
        command.upgrade(_config(url), "head")
        with log.engine.begin() as conn:
            assert list(conn.scalars(select(schema.archive_index.c.event_id))) == [2]
            assert sql.audit_count(conn, archived=False) == 1
            conn.execute(events.update().where(events.c.id == 2).values(action="changed"))
            assert sql.audit_count(conn, archived=False) == 2
        command.downgrade(_config(url), "0006")
        log.record("after downgrade")
        assert worker.status()["unarchived"] == 3


def test_archive_index_tracks_provenance_and_rollback(audit, archive):
    audit.record("first")
    worker = Archiver(audit, archive, stream=STREAM)
    worker.enable()
    worker.run_once()
    imports = schema.archive_imports
    with audit.engine.connect() as conn:
        with conn.begin():
            conn.execute(imports.insert().values(event_id=1, provenance='{"source":"s3"}'))
            assert sql.audit_count(conn, archived=True) == 0
            conn.execute(imports.delete())
            assert sql.audit_count(conn, archived=True) == 1
        conn.execute(schema.audit_events.update().values(action="changed"))
        assert sql.audit_count(conn, archived=True) == 0
        conn.rollback()
        assert sql.audit_count(conn, archived=True) == 1
