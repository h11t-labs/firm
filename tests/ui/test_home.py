"""The dashboard overview at ``/``: one block per part in that part's own form, and the part tag
on every attention item."""

from __future__ import annotations

from uuid import UUID

import pytest
import sqlalchemy

from firm._core.database import create_engine_for
from firm.audit import AuditLog, S3Storage
from firm.audit.archive import Archive
from firm.audit.object_store import ObjectStore
from firm.cache import Cache
from firm.channel import Channel
from firm.queue import schema as queue_schema
from firm.ui import build_dashboard
from firm.ui.app import DashboardApp, UIRequest
from tests.audit.conftest import MemoryS3


def _home(app: DashboardApp, **request) -> str:
    response = app.handle(UIRequest("GET", "/", **request))
    assert response.status == 200
    return response.body.decode()


def _all_parts(tmp_path) -> str:
    url = f"sqlite:///{tmp_path / 'app.db'}"
    engine = create_engine_for(url)
    queue_schema.create_all(engine)
    engine.dispose()
    with Cache(url, create_schema=True) as cache:
        cache.set("views/home", "x" * 100)
        cache.set("views/about", "x" * 50)
    with Channel(url, create_schema=True) as channel:
        channel.broadcast("chat", "hello")
    with AuditLog(url) as log:
        log.record("invoice.paid", subject=("Invoice", 7))
    return url


def test_home_shows_a_block_per_part_in_its_own_form(tmp_path) -> None:
    dash = build_dashboard(database_url=_all_parts(tmp_path))
    try:
        body = _home(DashboardApp(dash))
    finally:
        dash.close()
    assert "4 parts on SQLite · nothing needs attention" in body
    for name, href in (
        ("Queue", "/queue"),
        ("Cache", "/cache"),
        ("Channels", "/channels"),
        ("Audit", "/audit/overview"),
    ):
        assert f'<h2><a href="{href}">{name}</a>' in body
    assert '<div class="statebar home-bar"' in body  # the cache's space by key prefix
    assert '<i class="p1"' in body
    assert '<div class="cols home-cols"' in body  # the channels' messages per hour
    assert '<span class="l">messages kept</span><span class="n">1</span>' in body
    assert '<span class="name">Audit log' in body  # one audit row, with its verdict


def test_attention_items_carry_their_part(tmp_path) -> None:
    url = _all_parts(tmp_path)
    engine = create_engine_for(url)
    with engine.begin() as conn:
        conn.execute(queue_schema.pauses.insert().values(queue_name="billing", created_at=_now()))
    engine.dispose()
    dash = build_dashboard(database_url=url)
    try:
        body = _home(DashboardApp(dash))
    finally:
        dash.close()
    assert '<span class="tag">Queue</span><b>billing is paused</b>' in body


def test_system_section_lists_versions_storage_schemas_and_sign_in(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("FIRM_AUDIT_KEY", raising=False)
    from importlib import metadata

    dash = build_dashboard(database_url=_all_parts(tmp_path))
    try:
        body = _home(DashboardApp(dash))
    finally:
        dash.close()
    assert "<h2>System</h2>" in body
    assert f'<span class="v">{metadata.version("firm-ui")}</span>' in body
    assert '<span class="tag">queue ' in body
    assert '<span class="v">SQLite ' in body  # kind and the library's version
    assert '<span class="mono">app.db</span>' in body  # the file, never its directory
    assert str(tmp_path) not in body
    assert '<span class="v">All at head</span>' in body  # create_schema stamps each part
    assert '<span class="v">None here</span>' in body
    assert "FIRM_AUDIT_KEY not set here" in body


def test_system_section_names_each_s3_bucket_with_what_is_on_it(tmp_path) -> None:
    url = f"sqlite:///{tmp_path / 'cache.db'}"
    with Cache(url, create_schema=True) as cache:
        cache.set("a", "b")
    client = MemoryS3()
    log = AuditLog(storage=S3Storage("events", log_id=str(UUID(int=1)), client=client))
    log.record("invoice.paid", subject=("Invoice", 7))
    archive = Archive(ObjectStore("cold", client=client))
    dash = build_dashboard(cache_url=url, audit_s3=log, audit_archive=archive)
    try:
        body = _home(DashboardApp(dash))
    finally:
        dash.close()
    assert '<span class="d">S3 <span class="mono">events</span> · audit</span>' in body
    assert '<span class="d">S3 <span class="mono">cold</span> · archive</span>' in body
    assert '<span class="mono">cache.db</span>' in body


def test_system_section_reports_a_schema_behind(tmp_path) -> None:
    from firm.cache import schema as cache_schema

    url = _all_parts(tmp_path)
    engine = create_engine_for(url)
    with engine.begin() as conn:
        table = sqlalchemy.table(cache_schema.VERSION_TABLE, sqlalchemy.column("version_num"))
        conn.execute(table.update().values(version_num="0001"))
    engine.dispose()
    dash = build_dashboard(database_url=url)
    try:
        body = _home(DashboardApp(dash))
    finally:
        dash.close()
    assert '<div class="warn"><span class="l">Schemas</span><span class="v">1 behind</span>' in body
    assert "cache at 0001, head is " in body
    assert "alembic -c alembic.cache.ini upgrade head" in body
    assert "alembic.audit.ini" not in body  # only the module that is behind


@pytest.mark.parametrize("table", ["firm_queue_failed_executions", "firm_cache_entries"])
def test_an_unreadable_part_is_an_attention_line_not_an_error_page(tmp_path, table: str) -> None:
    url = _all_parts(tmp_path)
    dash = build_dashboard(database_url=url)
    try:
        app = DashboardApp(dash)
        with create_engine_for(url).begin() as conn:
            conn.execute(sqlalchemy.text(f"DROP TABLE {table}"))
        body = _home(app)
    finally:
        dash.close()
    part = "Queue" if "queue" in table else "Cache"
    assert f"<b>{part} could not be read</b>" in body
    assert f'href="/{part.lower()}">Open {part.lower()}</a>' in body
    assert "Open channels" in body  # the other parts still show


def test_an_unreadable_audit_log_is_an_attention_line_not_an_error_page(
    tmp_path, monkeypatch
) -> None:
    from firm.audit import queries as audit_queries

    def broken(conn):
        raise RuntimeError("unreachable")

    monkeypatch.setattr(audit_queries, "audit_stats", broken)
    dash = build_dashboard(database_url=_all_parts(tmp_path))
    try:
        body = _home(DashboardApp(dash))
    finally:
        dash.close()
    assert "<b>Integrity could not be read</b>" in body
    assert '<span class="word">Not readable</span>' in body
    assert "Open queue" in body


def test_system_section_survives_an_unreadable_version_table(tmp_path, monkeypatch) -> None:
    from firm.ui import app as app_module

    real = app_module.schema_revision

    def revision(conn, *, migrations_package, version_table):
        if "cache" in version_table:
            raise RuntimeError("permission denied")
        return real(conn, migrations_package=migrations_package, version_table=version_table)

    monkeypatch.setattr(app_module, "schema_revision", revision)
    dash = build_dashboard(database_url=_all_parts(tmp_path))
    try:
        body = _home(DashboardApp(dash))
    finally:
        dash.close()
    assert '<span class="v">1 not readable</span>' in body
    assert "cache: could not be read" in body and "the other 3 at head" in body


def _now():
    from firm._core.clock import now_utc

    return now_utc()


def test_s3_panel_links_without_scanning_bucket(tmp_path):
    from unittest.mock import Mock

    from firm.cache import S3Cache

    url = f"sqlite:///{tmp_path / 'cache.db'}"
    with Cache(url, create_schema=True):
        client = Mock(spec=MemoryS3)
        dash = build_dashboard(cache_url=url, cache_s3=S3Cache("objects", client=client))
        try:
            body = _home(DashboardApp(dash), prefix="/ops")
            assert 'href="/ops/s3/cache"' in body and "Alpha" in body
            assert not client.mock_calls
        finally:
            dash.close()


def test_s3_home_distinguishes_failures_partial_and_unknown(tmp_path):
    from firm.queue import S3Queue, job

    client = MemoryS3()
    queue = S3Queue("objects", client=client)
    task = job()(lambda: None)
    queue.enqueue(task)
    queue.fail(queue.claim())
    dash = build_dashboard(database_url=_all_parts(tmp_path), queue_s3=queue)
    try:
        app = DashboardApp(dash)
        start = client.request_count
        body = _home(app, prefix="/ops")
        assert client.request_count - start == 3
        assert "1 failed job on latest page" in body and 'href="/ops/s3/queue"' in body
        queue.enqueue_many([(task, (), {})] * 128)
        start = client.request_count
        body = _home(app)
        assert client.request_count - start == 3
        assert "latest page only" in body and "Nothing needs attention" not in body
        queue.set_paused(True)
        assert "Queue paused" in _home(app)
        client.fail_key = "queues"
        body = _home(app)
        assert "Queue status unknown" in body and "Open cache" in body
    finally:
        dash.close()
