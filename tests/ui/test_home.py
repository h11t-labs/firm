"""The dashboard overview at ``/``: one block per part in that part's own form, the part tag on
every attention item, and the *Running* section (versions, sign-in, databases, schema state)."""

from __future__ import annotations

from sqlalchemy import column, table

from firm._core.database import create_engine_for
from firm._core.schema_setup import schema_revision_state
from firm.audit import AuditLog
from firm.cache import Cache
from firm.cache import schema as cache_schema
from firm.channel import Channel
from firm.channel import schema as channel_schema
from firm.queue import schema as queue_schema
from firm.ui import build_dashboard
from firm.ui.app import DashboardApp, UIRequest
from firm.ui.auth import BasicAuth, ProxyHeaderAuth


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


def test_running_says_how_the_dashboard_runs(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("FIRM_AUDIT_KEY", "k" * 32)
    dash = build_dashboard(database_url=_all_parts(tmp_path))
    auth = BasicAuth(username="ops", password="secret")
    try:
        body = DashboardApp(dash, authenticator=auth).handle(
            UIRequest(
                "GET",
                "/",
                prefix="/firm",
                host="ops.example",
                scheme="https",
                headers=_basic("ops", "secret"),
            )
        )
    finally:
        dash.close()
    html = body.body.decode()
    assert "<h2>Running</h2>" in html
    assert "firm-ui " in html and "Python " in html
    assert '<span class="mono">https://ops.example/firm/</span>' in html
    assert "<dd>Basic auth</dd>" in html
    assert '<span class="mono">app.db</span>' in html  # a SQLite file by its name, not its path
    assert "queue, cache, channels and audit at the migrations&#39; head" in html
    assert "set · this process checks every log with it" in html
    assert '<span class="tag">firm-queue ' in html


def test_running_names_the_proxy_header_and_never_the_password() -> None:
    from firm.ui.app import _database_where, _sign_in_label

    proxy = ProxyHeaderAuth("X-Forwarded-User", trusted_proxies={"127.0.0.1"})
    assert _sign_in_label(proxy) == "Authenticating proxy · X-Forwarded-User header"
    assert _sign_in_label(None).startswith("None here")
    engine = create_engine_for("postgresql+psycopg://ops:hunter2@db.internal:5433/app")
    try:
        assert _database_where(engine) == "db.internal:5433/app"
    finally:
        engine.dispose()


def test_running_flags_a_schema_behind_its_migrations(tmp_path) -> None:
    url = _all_parts(tmp_path)
    engine = create_engine_for(url)
    with engine.begin() as conn:
        conn.execute(_restamp(cache_schema.VERSION_TABLE, "0001"))  # its first migration
    engine.dispose()
    dash = build_dashboard(database_url=url)
    try:
        body = _home(DashboardApp(dash))
    finally:
        dash.close()
    assert '<span class="dot warn"></span>cache behind: run alembic upgrade' in body


def test_schema_revision_state(tmp_path) -> None:
    engine = create_engine_for(f"sqlite:///{tmp_path / 'c.db'}")
    try:
        args = {
            "migrations_package": "firm.channel.migrations",
            "version_table": channel_schema.VERSION_TABLE,
        }
        with engine.connect() as conn:
            assert schema_revision_state(conn, **args) == "unstamped"
        channel_schema.create_all(engine)
        with engine.connect() as conn:
            assert schema_revision_state(conn, **args) == "current"
        with engine.begin() as conn:
            conn.execute(_restamp(channel_schema.VERSION_TABLE, "0001"))
        with engine.connect() as conn:
            assert schema_revision_state(conn, **args) == "behind"
        with engine.begin() as conn:  # a revision these migrations do not know: a newer release
            conn.execute(_restamp(channel_schema.VERSION_TABLE, "9999"))
        with engine.connect() as conn:
            assert schema_revision_state(conn, **args) == "unknown"
    finally:
        engine.dispose()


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


def _restamp(version_table: str, revision: str):
    """An UPDATE that moves a version stamp to ``revision``, as an older schema would carry."""
    return table(version_table, column("version_num")).update().values(version_num=revision)


def _now():
    from firm._core.clock import now_utc

    return now_utc()


def _basic(user: str, password: str):
    import base64

    from firm.ui.app import Headers

    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    return Headers([("Authorization", f"Basic {token}")])


def test_running_lists_the_logs_on_s3(tmp_path) -> None:
    from uuid import UUID

    from firm.audit import S3Storage
    from tests.audit.conftest import MemoryS3

    url = _all_parts(tmp_path)
    storage = S3Storage("events", stream=str(UUID(int=3)), client=MemoryS3())
    with AuditLog(storage=storage) as s3:
        s3.record("export.started")
        dash = build_dashboard(database_url=url, audit_s3=s3, audit_logs={"exports": s3})
        try:
            body = _home(DashboardApp(dash))
        finally:
            dash.close()
    assert "<dt>S3</dt><dd>audit · S3 and audit · exports</dd>" in body
    assert "4 parts on SQLite and S3" in body
