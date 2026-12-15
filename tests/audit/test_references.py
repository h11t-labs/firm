"""Related timelines share signed snapshots with the event."""

import asyncio
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

import pytest
from alembic import command
from click.testing import CliRunner
from sqlalchemy import create_engine, inspect, select

from firm.audit import AuditLog, Ref, S3Storage, queries, record, s3_queries, schema
from firm.audit.cli import main
from firm.audit.sql_archive import restore_sql
from tests.audit.test_migration import _config

STREAM = str(UUID(int=1))
KEY = "references-test-row-and-seal-key-0123456789"


@dataclass
class Dossier:
    id: int | None


def test_timeline(db_url: str) -> None:
    with AuditLog(db_url, mac_key=KEY) as log:
        case = Dossier(0)
        client = Ref("Client", UUID(int=2), "<client>")
        log.record("opened", subject=case)
        with log.scope(case):
            case.id = 2
            with log.scope(client):
                log.record(
                    "created",
                    subject=("Document", 1),
                    references=[("Dossier", "0"), client],
                    context={"id": client.id},
                )
            log.record("moved", references=[case])
        log.record("actor", actor=Dossier(0))
        timeline = log.history(related_to=Dossier(0))
        assert [r["action"] for r in timeline] == ["moved", "created", "opened"]
        assert timeline[1]["context"] == {"id": client.id}
        assert timeline[1]["references"] == [
            {"type": "Client", "id": str(client.id), "name": "<client>"},
            {"type": "Dossier", "id": "0", "name": None},
        ]
        assert log.history(related_to=client, subject=("Document", 1)) == [timeline[1]]
        assert log.history(subject=Dossier(0)) == [timeline[2]]
        assert log.history(related_to=case) == [timeline[0]]
        assert log.history(related_to=Dossier(0), limit=1) == timeline[:1]
        assert log.history(related_to=case, action="opened") == []

        with log.engine.connect() as conn:
            assert queries.audit_count(conn, related_to=Dossier(0)) == 3
            assert (
                queries.audit_search(conn, related_to=Dossier(0), limit=1, offset=1)[0]["action"]
                == "created"
            )

        assert not log.verify(full=True).tampered_count


@pytest.mark.parametrize("adapter", ["sql", "s3"])
def test_prepared_timeline(adapter, db_url, object_client):
    log = (
        AuditLog(db_url, mac_key=KEY)
        if adapter == "sql"
        else AuditLog(storage=S3Storage("events", stream=STREAM, client=object_client), mac_key=KEY)
    )
    with log:
        case = Dossier(0)
        client = Ref("Client", UUID(int=2), "<client>")
        log.record("opened", subject=case)
        with log.scope(case):
            case.id = 2
            with log.scope(client):
                log.record(
                    "created",
                    subject=("Document", 1),
                    references=[("Dossier", "0"), client],
                    context={"id": client.id},
                )
            prepared = log.prepare("moved", references=[case])
        log.write(prepared)
        log.write(prepared)
        log.record("actor", actor=Dossier(0))
        timeline = log.history(related_to=Dossier(0))
        assert [r["action"] for r in timeline] == ["moved", "created", "opened"]
        assert timeline[1]["context"] == {"id": client.id}
        assert timeline[1]["references"] == [
            {"type": "Client", "id": str(client.id), "name": "<client>"},
            {"type": "Dossier", "id": "0", "name": None},
        ]
        assert log.get(timeline[1]["id"]) == timeline[1]
        assert log.history(related_to=client, subject=("Document", 1)) == [timeline[1]]
        assert log.history(subject=Dossier(0)) == [timeline[2]]
        assert log.history(related_to=case) == [timeline[0]]
        assert log.history(related_to=Dossier(0), limit=1) == timeline[:1]
        assert log.history(related_to=case, action="opened") == []

        def check(api, source):
            assert api.audit_count(source, related_to=Dossier(0)) == 3
            assert (
                api.audit_search(source, related_to=Dossier(0), limit=1, offset=1)[0]["action"]
                == "created"
            )

        if adapter == "sql":
            with log.engine.connect() as conn:
                check(queries, conn)
        else:
            check(s3_queries, log)
        assert not log.verify(full=True).tampered_count


def test_restore(audit, archive, tmp_path, object_client):
    audit.record("linked", references=[Dossier(3)])
    receipt = archive.export_sql(audit, stream=STREAM, batch_id=str(UUID(int=4)))
    with AuditLog(f"sqlite:///{tmp_path / 'restore.db'}") as target:
        restore_sql(archive, [receipt], target)
        assert target.history(related_to=Dossier(3)) == audit.history()
    with AuditLog(storage=S3Storage("events", stream=STREAM, client=object_client)) as s3:
        with s3.scope(Dossier(99)):
            archive.restore_s3([receipt], s3)
        assert not s3.history(related_to=Dossier(99))
        assert s3.history(related_to=Dossier(3))[0]["action"] == "linked"


def test_scope_and_transaction(audit: AuditLog) -> None:
    with pytest.raises(RuntimeError), audit.scope(Dossier(1)), audit.engine.begin() as conn:
        audit.record("rollback", conn=conn)
        raise RuntimeError
    with audit.scope(Dossier(2)), audit.engine.begin() as conn:
        record(conn, "standalone", references=[Dossier(3)])
        audit.record("scoped", conn=conn)
    audit.record("outside")
    assert audit.history(related_to=Dossier(1)) == []
    assert [r["action"] for r in audit.history(related_to=Dossier(2))] == ["scoped"]
    assert [r["action"] for r in audit.history(related_to=Dossier(3))] == ["standalone"]
    audit.max_age = -1
    assert audit.retention.run_once() == 3
    with audit.engine.connect() as conn:
        assert conn.execute(select(schema.audit_references)).all() == []


def test_scopes_are_task_local(audit: AuditLog) -> None:
    async def write(i: int) -> None:
        with audit.scope(Dossier(i)):
            await asyncio.sleep(0)
            audit.record(str(i))

    async def run() -> None:
        await asyncio.gather(write(1), write(2))

    asyncio.run(run())
    assert [r["action"] for r in audit.history(related_to=Dossier(1))] == ["1"]


@pytest.mark.parametrize("bad", ["Dossier", Dossier(None), ("", 1), None])
def test_bad_reference(audit: AuditLog, bad: object) -> None:
    with pytest.raises(ValueError):
        audit.record("invalid", references=[bad])
    assert not audit.history()


def test_upgrade_and_cli(tmp_path: Path) -> None:
    url = f"sqlite:///{tmp_path / 'upgrade.db'}"
    command.upgrade(_config(url), "0002")
    with AuditLog(url, create_schema=False) as log:
        log.record("legacy", subject=Dossier(1))
    command.upgrade(_config(url), "head")
    with AuditLog(url, create_schema=False) as log:
        log.record("linked", references=[Dossier(1)])
        log.record("unrelated")
    args = ["history", "--database-url", url, "--related-to"]
    result = CliRunner().invoke(main, [*args, "Dossier:1"])
    assert result.exit_code == 0 and "linked" in result.output and "legacy" in result.output
    assert "unrelated" not in result.output
    assert CliRunner().invoke(main, [*args, "Dossier"]).exit_code == 2
    with pytest.raises(RuntimeError, match="populated"):
        command.downgrade(_config(url), "0002")


def test_links_are_signed(db_url: str) -> None:
    with AuditLog(db_url, mac_key=KEY, on_finding=lambda alert: None) as log:
        log.record("created", references=[Dossier(7)])
        with log.engine.begin() as conn:
            table = schema.audit_events
            payload = conn.execute(select(table.c.context)).scalar_one()
            conn.execute(table.update().values(context=payload.replace("Dossier", "Changed")))
        assert log.verify(full=True).tampered_count == 1


def test_index_failure_rolls_back(audit: AuditLog, monkeypatch: pytest.MonkeyPatch) -> None:
    from firm.audit import events

    def fail(*args: object) -> None:
        raise RuntimeError("index unavailable")

    monkeypatch.setattr(events, "index_links", fail)
    with pytest.raises(RuntimeError, match="index unavailable"):
        audit.record("created", references=[Dossier(7)])
    assert audit.history() == []


def test_auto_create_before_migration(tmp_path: Path) -> None:
    url = f"sqlite:///{tmp_path / 'mixed.db'}"
    command.upgrade(_config(url), "0002")
    with AuditLog(url) as log:
        log.record("linked", references=[Dossier(7)])
    command.upgrade(_config(url), "head")
    with AuditLog(url, create_schema=False) as log:
        assert log.history(related_to=Dossier(7))[0]["action"] == "linked"


def test_collation_equivalent_links(audit: AuditLog) -> None:
    audit.record("case", references=[("Case", "Abc"), ("Case", "abc")])
    for ident in ("Abc", "abc"):
        rows = audit.history(related_to=("Case", ident))
        assert len(rows) == 1
        assert [ref["id"] for ref in rows[0]["references"]] == ["Abc", "abc"]


def test_prune_without_sqlite_foreign_keys() -> None:
    engine = create_engine("sqlite://")
    try:
        with AuditLog(engine=engine, max_age=-1) as log:
            log.record("old", references=[Dossier(7)])
            assert log.retention.run_once() == 1
            log.record("new")
            assert log.history(related_to=Dossier(7)) == []
            with engine.connect() as conn:
                assert conn.execute(select(schema.audit_references)).all() == []
    finally:
        engine.dispose()


def test_reference_migration_offline_and_incompatible(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    url = f"sqlite:///{tmp_path / 'old.db'}"
    command.upgrade(_config(url), "0002:0003", sql=True)
    assert "CREATE TABLE firm_audit_references" in capsys.readouterr().out
    command.upgrade(_config(url), "0001")
    engine = create_engine(url)
    try:
        assert not inspect(engine).has_table("firm_audit_references")
        command.upgrade(_config(url), "0002")
        schema.audit_references.create(engine)
        with engine.begin() as conn:
            conn.exec_driver_sql("ALTER TABLE firm_audit_references ADD COLUMN incompatible TEXT")
        with pytest.raises(RuntimeError, match="Incompatible"):
            command.upgrade(_config(url), "0003")
    finally:
        engine.dispose()


def test_scope_inheritance_and_name_precedence(audit: AuditLog) -> None:
    class Client:
        def __firm_audit_ref__(self) -> Ref:
            return Ref("Client", 1, "initial")

    async def child() -> None:
        audit.record(
            "child", subject=Dossier(7), references=[Ref("Client", 1, "last"), client_pair]
        )

    async def run() -> None:
        with audit.scope(Client(), Dossier(7)), AuditLog(engine=audit.engine) as other:
            other.record("independent")
            task = asyncio.create_task(child())
        await task

    client_pair = ("Client", 1)
    asyncio.run(run())
    rows = audit.history(related_to=client_pair)
    assert len(rows) == 1
    assert rows[0]["references"] == [{"type": "Client", "id": "1", "name": "last"}]


def test_reference_limits_precede_insert(audit: AuditLog) -> None:
    with pytest.raises(ValueError, match="255"):
        audit.record("oversized", references=[("Document", "x" * 256)])
    with pytest.raises(ValueError, match="65535"):
        audit.record("oversized", references=[Ref("Document", 1, "x" * 65536)])
    assert audit.history() == []


def test_move_preserves_original_links(audit: AuditLog) -> None:
    source, destination = Dossier(1), Dossier(2)
    doc = ("Document", 7)
    audit.record("created", subject=doc, references=[source])
    audit.record("moved", subject=doc, references=[source, destination])
    audit.record("edited", subject=doc, references=[destination])
    assert [r["action"] for r in audit.history(related_to=source)] == ["moved", "created"]
    assert [r["action"] for r in audit.history(related_to=destination)] == ["edited", "moved"]
    assert len(audit.history(subject=doc)) == 3


def test_upgrade_from_sql_references_to_archives(tmp_path: Path) -> None:
    url = f"sqlite:///{tmp_path / 'references.db'}"
    command.upgrade(_config(url), "0003")
    with AuditLog(url, create_schema=False, mac_key=KEY) as log:
        log.record("linked", references=[Dossier(9)])
        expected = log.history(related_to=Dossier(9))
        assert not inspect(log.engine).has_table(schema.archive_policy.name)
        assert not inspect(log.engine).has_table(schema.s3_outbox.name)
    command.upgrade(_config(url), "head")
    with AuditLog(url, create_schema=False, mac_key=KEY) as log:
        assert inspect(log.engine).has_table(schema.archive_policy.name)
        assert inspect(log.engine).has_table(schema.s3_outbox.name)
        assert log.history(related_to=Dossier(9)) == expected
        assert log.verify(full=True).tampered_count == 0
