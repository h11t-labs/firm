"""The audit overview: one log at a glance, for SQL tables and for an S3 log."""

from __future__ import annotations

from uuid import UUID

from firm.audit import AuditLog, S3Storage
from firm.audit.queries import IntegrityConfig, integrity_state
from firm.ui import build_dashboard, render
from firm.ui.app import DashboardApp, UIRequest
from tests.audit.conftest import MemoryS3


def _get(app: DashboardApp, path: str, query: str = "") -> tuple[int, str, dict[str, str]]:
    response = app.handle(UIRequest("GET", path, query=query))
    return response.status, response.body.decode(), dict(response.headers)


def test_overview_summarises_a_sql_log(tmp_path) -> None:
    url = f"sqlite:///{tmp_path / 'audit.db'}"
    with AuditLog(url) as log:
        for action in ("invoice.paid", "invoice.paid", "user.login"):
            log.record(action, subject=("Invoice", 7), actor=("User", 1))
    dash = build_dashboard(audit_url=url)
    try:
        status, body, _ = _get(DashboardApp(dash), "/audit/overview")
    finally:
        dash.close()
    assert status == 200
    assert "3 events across 2 actions. Last event " in body
    assert '<span class="tag">SQLite</span>' in body
    # the two views of the log, with the event count on the list
    assert 'class="active" href="/audit/overview" aria-current="page">Overview' in body
    assert 'href="/audit">Events<span class="n">3</span>' in body
    # seven day columns, today last and holding all three
    assert body.count('<i style="--h:') == 7
    assert ": 3 events" in body and "3 events · UTC" in body
    # actions ranked by count, each linking to the filtered list
    assert body.index("invoice.paid") < body.index("user.login")
    assert 'href="/audit?action=invoice.paid"' in body
    assert 'href="/audit">All 3 events' in body
    # no tamper-evidence in use: the integrity strip says so and there is no protection bar
    assert "Not configured" in body and "statebar seal" not in body


def test_overview_of_an_empty_log(tmp_path) -> None:
    url = f"sqlite:///{tmp_path / 'audit.db'}"
    AuditLog(url).close()
    dash = build_dashboard(audit_url=url)
    try:
        status, body, _ = _get(DashboardApp(dash), "/audit/overview")
    finally:
        dash.close()
    assert status == 200
    assert "No events recorded." in body and "No audit events recorded." in body
    assert "By action" not in body


def test_overview_of_an_s3_log_and_the_tab_redirect() -> None:
    client = MemoryS3()
    with AuditLog(storage=S3Storage("events", stream=str(UUID(int=1)), client=client)) as log:
        log.record("b")
        log.record("a")
        log.record("b")
        dash = build_dashboard(audit_s3=log)
        try:
            app = DashboardApp(dash)
            # no SQL log: the Audit tab's link lands on the S3 overview
            status, _, headers = _get(app, "/audit/overview")
            assert status in (302, 303) and headers["Location"] == "/audit/s3/overview"
            status, body, _ = _get(app, "/audit/s3/overview")
        finally:
            dash.close()
    assert status == 200
    assert "3 events across 2 actions." in body and '<span class="tag">S3</span>' in body
    assert 'href="/audit/s3?action=b"' in body and 'href="/audit/s3">All 3 events' in body
    assert body.count('<i style="--h:') == 7
    assert "statebar seal" not in body  # an S3 log's index keeps no protection class per event
    assert 'class="last"' not in body  # nor when each action was last recorded


def test_protection_bar_shows_the_three_classes_and_goes_plain_when_tampered() -> None:
    from firm._core.clock import now_utc

    stats = {"events": 10, "actions": 1, "last_event_at": None}
    counts = {"sealed": 7, "unsealed": 2, "unprotected": 1}
    config = IntegrityConfig(key_configured=True, sealing_active=True, sealing_since=None)

    def page(status: dict | None, seal_counts: dict | None = counts) -> str:
        return render.audit_overview_page(
            ["audit"],
            stats,
            [],
            daily=[],
            actions=[],
            seal_counts=seal_counts,
            integrity=integrity_state(status, config),
        )

    calm = page(None)
    assert '<i class="sealed" style="--n:7">' in calm and "Signed, not yet sealed" in calm
    assert '<div class="statebar seal"' in calm
    assert calm.count(">Integrity<") == 1  # the strip names itself; no second heading above it
    tampered = page(
        {
            "outcome": "tampered",
            "ran_at": now_utc(),
            "tampered_count": 1,
            "affected_identifiers": None,
        }
    )
    # green means "fine": beside a tamper finding the sealed share is drawn without it
    assert '<div class="statebar seal plain"' in tampered and "TAMPERED" in tampered
    # tamper-evidence off draws no bar at all
    assert "statebar seal" not in page(None, None)


def test_day_chart_is_left_out_when_the_storage_cannot_count_cheaply() -> None:
    stats = {"events": 4, "actions": 1, "last_event_at": None}
    body = render.audit_overview_page(
        ["audit"],
        stats,
        [],
        daily=None,
        actions=[{"action": "a", "count": 4, "last_event_at": None}],
    )
    assert "Not shown: counting per day" in body and '<div class="cols days"' not in body


def test_s3_overview_is_cheap_on_a_cold_multi_page_log(monkeypatch) -> None:
    client = MemoryS3()
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 16)

    def log() -> AuditLog:
        return AuditLog(storage=S3Storage("events", stream=str(UUID(int=1)), client=client))

    with log() as writer:
        for i in range(80):
            writer.record(f"change.{i % 5}")

    def deny(**kwargs):
        raise AssertionError("read-only dashboard attempted a write")

    monkeypatch.setattr(client, "put_object", deny)
    monkeypatch.setattr(client, "delete_objects", deny)
    start = client.request_count
    with log() as reader:
        dash = build_dashboard(audit_s3=reader)
        try:
            status, body, _ = _get(DashboardApp(dash), "/audit/s3/overview")
        finally:
            dash.close()
    assert status == 200 and "80 events across 5 actions." in body
    assert ": 80 events" in body  # all of them counted on today's column
    assert client.request_count - start <= 30
