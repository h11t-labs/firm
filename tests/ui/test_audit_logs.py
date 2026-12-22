"""Several audit logs on one dashboard: named logs beside the default SQL and S3 logs, the log
picker, their routes, and the queue overview's integrity strip across all of them."""

from __future__ import annotations

from uuid import UUID

import pytest
from sqlalchemy import Engine

from firm._core.database import create_engine_for
from firm.audit import AuditLog, S3Storage
from firm.audit import queries as audit_queries
from firm.queue import schema as queue_schema
from firm.ui import build_dashboard
from firm.ui.app import DashboardApp, UIRequest
from firm.ui.context import Dashboard
from tests.audit.conftest import MemoryS3
from tests.ui.test_integrity import _status


def _get(app: DashboardApp, path: str, query: str = "") -> tuple[int, str, dict[str, str]]:
    response = app.handle(UIRequest("GET", path, query=query))
    return response.status, response.body.decode(), dict(response.headers)


def _sql_log(tmp_path, name: str, actions: tuple[str, ...]) -> str:
    url = f"sqlite:///{tmp_path / f'{name}.db'}"
    with AuditLog(url) as log:
        for action in actions:
            log.record(action, subject=("Invoice", 7))
    return url


def test_named_sql_log_uses_its_existing_engine() -> None:
    log = AuditLog("sqlite://")
    log.record("invoice.paid")
    dash = build_dashboard(audit_logs={"billing": log})
    try:
        app = DashboardApp(dash)
        for suffix in ("", "/overview", "/1"):
            status, body, _ = _get(app, "/audit/log/billing" + suffix)
            assert status == 200 and "invoice.paid" in body
        assert not dash.audit_sources()[0].is_s3
    finally:
        dash.close()
    assert log._closed


def test_a_single_log_shows_no_picker(tmp_path) -> None:
    url = _sql_log(tmp_path, "main", ("a",))
    dash = build_dashboard(audit_url=url)
    try:
        _, body, _ = _get(DashboardApp(dash), "/audit/overview")
    finally:
        dash.close()
    assert '<nav class="sub"' not in body


def test_named_logs_get_a_picker_and_their_own_pages(tmp_path) -> None:
    main = _sql_log(tmp_path, "main", ("a",))
    billing = _sql_log(tmp_path, "billing", ("invoice.paid", "invoice.paid"))
    client = MemoryS3()
    with AuditLog(storage=S3Storage("events", stream=str(UUID(int=2)), client=client)) as s3:
        s3.record("export.started")
        dash = build_dashboard(audit_url=main, audit_logs={"billing": billing, "exports": s3})
        try:
            app = DashboardApp(dash)
            status, body, _ = _get(app, "/audit/log/billing/overview")
            assert status == 200
            assert "2 events across 1 action." in body
            assert '<span class="tag">billing · SQLite</span>' in body
            # one pill per log, the shown one active, named logs tagged with their storage
            assert 'href="/audit/overview">Database</a>' in body
            assert (
                'class="active" href="/audit/log/billing/overview" aria-current="page">'
                'billing<span class="k">SQLite</span>'
            ) in body
            assert 'href="/audit/log/exports/overview">exports<span class="k">S3</span>' in body
            # the overview's links stay inside this log
            assert 'href="/audit/log/billing?action=invoice.paid"' in body

            status, body, _ = _get(app, "/audit/log/billing", "action=invoice.paid")
            assert status == 200 and "<b>2</b> of 2 events" in body
            assert 'href="/audit/log/billing/1"' in body
            status, body, _ = _get(app, "/audit/log/billing/1")
            assert status == 200 and "invoice.paid" in body
            assert 'href="/audit/log/billing"' in body  # the way back

            status, body, _ = _get(app, "/audit/log/exports")
            assert status == 200 and "export.started" in body

            # the default log keeps its own addresses
            status, body, _ = _get(app, "/audit")
            assert status == 200 and "1 event" in body
        finally:
            dash.close()


@pytest.mark.parametrize(
    "path", ["/audit/log/nope", "/audit/log/nope/overview", "/audit/log/billing/99", "/audit/s3"]
)
def test_unknown_logs_and_events_are_not_found(tmp_path, path: str) -> None:
    billing = _sql_log(tmp_path, "billing", ("a",))
    dash = build_dashboard(audit_logs={"billing": billing})
    try:
        status, _, _ = _get(DashboardApp(dash), path)
    finally:
        dash.close()
    assert status == 404


def test_without_a_default_log_the_tab_lands_on_the_first_named_one(tmp_path) -> None:
    billing = _sql_log(tmp_path, "billing", ("a",))
    dash = build_dashboard(audit_logs={"billing": billing})
    try:
        app = DashboardApp(dash)
        assert "audit" in dash.parts
        status, _, headers = _get(app, "/audit/overview")
        assert status in (302, 303)
        assert headers["Location"] == "/audit/log/billing/overview"
        status, _, headers = _get(app, "/audit", "action=a")
        assert headers["Location"] == "/audit/log/billing?action=a"
    finally:
        dash.close()


@pytest.mark.parametrize("name", ["", "has space", "a/b", "-lead", "x" * 65])
def test_log_names_must_be_url_safe(name: str) -> None:
    with pytest.raises(ValueError, match="audit log name"):
        Dashboard(audit_logs={name: AuditLog("sqlite://")})


def test_a_url_without_an_audit_table_is_refused(tmp_path) -> None:
    with pytest.raises(ValueError, match="no firm_audit_events table"):
        build_dashboard(audit_logs={"empty": f"sqlite:///{tmp_path / 'empty.db'}"})


def test_close_releases_every_log(tmp_path) -> None:
    billing = _sql_log(tmp_path, "billing", ("a",))

    class Closable:
        closed = False

        def close(self) -> None:
            self.closed = True

    s3 = Closable()
    dash = build_dashboard(audit_logs={"billing": billing})
    dash.audit_logs["exports"] = s3  # type: ignore[assignment]
    engine = dash.audit_logs["billing"]
    assert isinstance(engine, Engine)
    disposed = []
    engine.dispose = lambda *a, **kw: disposed.append(True)  # type: ignore[method-assign]
    dash.close()
    assert s3.closed and disposed


def test_home_names_the_log_that_needs_attention(tmp_path, monkeypatch) -> None:
    url = f"sqlite:///{tmp_path / 'app.db'}"
    engine = create_engine_for(url)
    queue_schema.create_all(engine)
    engine.dispose()
    main = _sql_log(tmp_path, "main", ("a",))
    billing = _sql_log(tmp_path, "billing", ("a",))

    def status_row(conn):  # the billing log alone was found tampered
        if "billing" in str(conn.engine.url):
            return _status(outcome="tampered", tampered_count=1)
        return None

    monkeypatch.setattr(audit_queries, "verify_status_row", status_row)
    dash = build_dashboard(queue_url=url, audit_url=main, audit_logs={"billing": billing})
    try:
        app = DashboardApp(dash)
        _, home, _ = _get(app, "/")
        _, queue, _ = _get(app, "/queue")
    finally:
        dash.close()
    assert '<span class="tag">Audit</span><b>billing: integrity tampered</b>' in home
    assert 'href="/audit/log/billing/overview">Open log</a>' in home
    # each log has its own row in the Audit block, with its verdict
    assert 'href="/audit/overview"><span class="dot ' in home
    assert '<span class="name">Database' in home
    assert '<span class="name alarm">billing' in home
    # the queue page carries no audit alarm of its own
    assert "integrity" not in queue.lower()


def test_alarms_of_every_log_show_above_the_picker(tmp_path, monkeypatch) -> None:
    main = _sql_log(tmp_path, "main", ("a",))
    billing = _sql_log(tmp_path, "billing", ("a",))
    broken = _sql_log(tmp_path, "broken", ("a",))

    def status_row(conn):
        if "billing" in str(conn.engine.url):
            return _status(outcome="tampered", tampered_count=1)
        if "broken" in str(conn.engine.url):
            raise RuntimeError("unreachable")
        return None

    monkeypatch.setattr(audit_queries, "verify_status_row", status_row)
    dash = build_dashboard(audit_url=main, audit_logs={"broken": broken, "billing": billing})
    line = "<b>billing: integrity tampered</b>"
    link = 'href="/audit/log/billing/overview">Open log</a>'
    try:
        app = DashboardApp(dash)
        for path in ("/audit/overview", "/audit", "/audit/1"):  # another log is open
            status, body, _ = _get(app, path)
            assert status == 200
            assert body.index(line) < body.index('<nav class="sub"')
            assert link in body
            # an unreadable log is reported, after the tampering, and does not break this page
            assert body.index(line) < body.index("broken: integrity could not be read")
        for path in ("/audit/log/billing/overview", "/audit/log/billing"):
            _, body, _ = _get(app, path)
            assert line in body and link not in body  # its full verdict is on the page
        _, body, _ = _get(app, "/audit/log/billing/1")
        assert line in body and link in body  # an event page has no verdict of its own
    finally:
        dash.close()


def test_the_verdict_looks_the_same_on_overview_and_events(tmp_path, monkeypatch) -> None:
    main = _sql_log(tmp_path, "main", ("a",))
    status = _status(outcome="warning", warning_count=2)
    monkeypatch.setattr(audit_queries, "verify_status_row", lambda conn: status)
    dash = build_dashboard(audit_url=main)
    try:
        app = DashboardApp(dash)
        blocks = []
        for path in ("/audit/overview", "/audit"):
            _, body, _ = _get(app, path)
            start = body.index('<div class="integrity warn banner"')
            blocks.append(body[start : body.index("</ul>", start)])
    finally:
        dash.close()
    assert blocks[0] == blocks[1]


def test_a_single_log_has_no_alarm_line(tmp_path, monkeypatch) -> None:
    main = _sql_log(tmp_path, "main", ("a",))
    monkeypatch.setattr(
        audit_queries,
        "verify_status_row",
        lambda conn: _status(outcome="tampered", tampered_count=1),
    )
    dash = build_dashboard(audit_url=main)
    try:
        _, body, _ = _get(DashboardApp(dash), "/audit/overview")
    finally:
        dash.close()
    assert "TAMPERED" in body and "log-alerts" not in body


def test_cli_takes_named_logs(tmp_path, monkeypatch, capsys) -> None:
    from firm.ui import cli

    billing = _sql_log(tmp_path, "billing", ("a",))
    seen: list[Dashboard] = []

    class Server:
        def serve_forever(self) -> None:
            raise KeyboardInterrupt

        def shutdown(self) -> None: ...

        def server_close(self) -> None: ...

    def fake_server(dashboard, *args, **kwargs):
        seen.append(dashboard)
        return Server()

    monkeypatch.setattr(cli, "create_server", fake_server)
    cli.main(["--insecure", "--audit-log", f"billing={billing}"])
    assert [s.key for s in seen[0].audit_sources()] == ["log:billing"]

    for argv, message in (
        (["--audit-log", "billing"], "takes NAME=VALUE"),
        (["--audit-log", f"b={billing}", "--audit-log", f"b={billing}"], "used twice"),
        (["--audit-s3-log", "x=1"], "needs --audit-s3-bucket"),
    ):
        with pytest.raises(SystemExit):
            cli.main(["--insecure", *argv])
        assert message in capsys.readouterr().err
