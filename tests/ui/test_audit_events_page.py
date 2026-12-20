"""The audit events page's time filter, Action menu, day headings and change summaries, and the
event detail page."""

from __future__ import annotations

from datetime import datetime, timedelta
from uuid import UUID

from firm._core.clock import now_utc
from firm.audit import AuditLog, S3Storage, schema
from firm.ui import build_dashboard, render
from firm.ui.app import DashboardApp, UIRequest
from tests.audit.conftest import MemoryS3

_STATS = {"events": 1, "actions": 1, "last_event_at": None}


def _get(app: DashboardApp, path: str, query: str = "") -> tuple[int, str]:
    response = app.handle(UIRequest("GET", path, query=query))
    return response.status, response.body.decode()


def _rows(body: str) -> str:
    """The events table's body: the Action menu above it names every action of the log."""
    return body.split("<tbody>", 1)[1].split("</tbody>", 1)[0]


def _row(**overrides) -> dict:
    row = {
        "id": 1,
        "action": "invoice.paid",
        "subject_type": "Invoice",
        "subject_id": "7",
        "subject_label": None,
        "actor_type": None,
        "actor_id": None,
        "actor_label": None,
        "correlation_id": None,
        "created_at": now_utc(),
        "row_mac": None,
        "data": None,
        "changes": None,
        "context": None,
    }
    return row | overrides


def _sql_log_at(tmp_path, ages: dict[str, timedelta]) -> str:
    """A SQLite audit log holding one event per action, recorded ``age`` ago."""
    url = f"sqlite:///{tmp_path / 'audit.db'}"
    now = now_utc()
    with AuditLog(url) as log, log.engine.begin() as conn:
        for action, age in ages.items():
            conn.execute(schema.audit_events.insert().values(action=action, created_at=now - age))
    return url


def test_time_filter_narrows_count_and_rows(tmp_path) -> None:
    url = _sql_log_at(
        tmp_path,
        {"fresh": timedelta(minutes=5), "today": timedelta(hours=5), "old": timedelta(days=3)},
    )
    dash = build_dashboard(audit_url=url)
    try:
        app = DashboardApp(dash)
        status, body = _get(app, "/audit", "period=1h")
        assert status == 200
        assert "<b>1</b> of 3 events" in body
        assert "fresh" in _rows(body) and "old" not in _rows(body)
        # the chip names the window and removes only it
        assert '<span class="k">time</span> Last hour' in body
        assert 'class="filter-chip" href="/audit"' in body
        assert '<option value="1h" selected>Last hour</option>' in body
        status, body = _get(app, "/audit", "period=24h")
        assert "<b>2</b> of 3 events" in body
        status, body = _get(app, "/audit", "period=7d&action=old")
        assert "<b>1</b> of 3 events" in body
        # the sort links keep the window
        assert 'href="/audit?period=7d&action=old&dir=asc"' in body
        # one UTC day, as the overview's day columns link it
        day = (now_utc() - timedelta(days=3)).date()
        status, body = _get(app, "/audit", f"period={day.isoformat()}")
        assert status == 200 and "<b>1</b> of 3 events" in body and "old" in _rows(body)
        assert f"{day.day} {day:%B %Y}" in body  # the chip and the menu name the day
        for bad in ("period=bogus", "period=2026-13-45", "period=1w", "period=9999-12-31"):
            status, body = _get(app, "/audit", bad)
            assert status == 400 and "Invalid time filter." in body
    finally:
        dash.close()


def test_action_is_a_menu_that_keeps_the_current_filter(tmp_path) -> None:
    url = _sql_log_at(tmp_path, {"b.one": timedelta(0), "a.two": timedelta(0)})
    dash = build_dashboard(audit_url=url)
    try:
        app = DashboardApp(dash)
        status, body = _get(app, "/audit", "action=b.one")
        assert status == 200
        assert '<select name="action"><option value="">Any action</option>' in body
        assert '<option value="b.one" selected>b.one</option>' in body
        assert '<option value="a.two">a.two</option>' in body
        # a filter on an action the log has never recorded stays selected, so Apply keeps it
        status, body = _get(app, "/audit", "action=%3Cnone%3E")
        assert '<option value="&lt;none&gt;" selected>&lt;none&gt;</option>' in body
        # the Type:id fields stay free text
        assert '<input type="text" name="subject" value="">' in body
    finally:
        dash.close()


def test_action_falls_back_to_free_text_past_the_menu_size() -> None:
    stats = {"events": 3, "actions": 3, "last_event_at": None}
    actions = [{"action": "a", "count": 1, "last_event_at": None}]  # fewer than the log has
    body = render.audit_page(["audit"], stats, [], {"action": "a"}, actions=actions)
    assert '<select name="action">' not in body
    assert '<input type="text" name="action" value="a">' in body


def test_day_headings_name_today_and_yesterday_and_keep_the_date() -> None:
    now = datetime(2026, 12, 20, 12, 0)
    rows = [
        _row(id=3, created_at=now - timedelta(hours=1)),
        _row(id=2, created_at=now - timedelta(days=1)),
        _row(id=1, created_at=now - timedelta(days=4)),
    ]
    body = render.audit_page(["audit"], _STATS, rows, {}, now=now)
    assert 'Today<span class="day-date">20 December 2026</span>' in body
    assert 'Yesterday<span class="day-date">19 December 2026</span>' in body
    assert 'scope="colgroup">16 December 2026</th>' in body


def test_subject_cell_shows_the_change_instead_of_the_data_preview() -> None:
    long = "x" * 80
    rows = [
        _row(
            id=2,
            data={"note": "kept on the detail page"},
            changes={"status": ["pending", "<b>paid</b>"], "total": [1, long], "tag": "new"},
        ),
        _row(id=1, data={"rows": 100}),
    ]
    body = render.audit_page(["audit"], _STATS, rows, {}, now=now_utc())
    assert "Subject and change" in body
    change = body.split('<span class="cut data change"', 1)[1].split("</td>", 1)[0]
    assert '<span class="field">status</span> <s>pending</s> → ' in change
    assert "&lt;b&gt;paid&lt;/b&gt;" in change and "<b>paid</b>" not in change
    assert "x" * 39 + "…" in change and long not in change  # cut with an ellipsis
    assert '<span class="field">tag</span> <span class="to">new</span>' in change
    assert "kept on the detail page" not in body  # the change replaces the data preview
    assert 'class="mono cut data" title="{&#34;rows&#34;:100}"' in body  # no change: it stays


def test_overview_latest_events_show_changes(tmp_path) -> None:
    url = f"sqlite:///{tmp_path / 'audit.db'}"
    with AuditLog(url) as log:
        log.record("invoice.paid", subject=("Invoice", 7), changes={"status": ["open", "paid"]})
    dash = build_dashboard(audit_url=url)
    try:
        status, body = _get(DashboardApp(dash), "/audit/overview")
    finally:
        dash.close()
    assert status == 200 and "Subject and change" in body
    assert '<span class="field">status</span> <s>open</s> → <span class="to">paid</span>' in body


def test_detail_page_lists_facts_changes_and_json(tmp_path) -> None:
    url = f"sqlite:///{tmp_path / 'audit.db'}"
    with AuditLog(url) as log:
        log.record(
            "invoice.paid",
            subject=("Invoice", 7),
            actor=("User", 1),
            correlation_id="req-9",
            data={"amount": 4200},
            changes={"status": ["pending", "<i>paid</i>"], "note": {"a": 1}},
            context={"ip": "10.0.0.1"},
            references=[("Order", 3)],
        )
    dash = build_dashboard(audit_url=url)
    try:
        status, body = _get(DashboardApp(dash), "/audit/1")
    finally:
        dash.close()
    assert status == 200
    assert '<div class="titlebar"><div><h1>Event #1</h1>' in body
    assert "invoice.paid · Invoice:7 · " in body
    # a flat definition list; subject, actor and trace link to the events they share
    assert '<dt>Subject</dt><dd><a href="/audit?subject=Invoice%3A7"' in body
    assert '<dt>Actor</dt><dd><a href="/audit?actor=User%3A1"' in body
    assert 'href="/audit?correlation_id=req-9"' in body and "<dt>Recorded</dt>" in body
    # changes as before/after rows, escaped; a non-pair value has no before
    assert '<th scope="row" class="mono">status</th><td class="before">pending</td>' in body
    assert "&lt;i&gt;paid&lt;/i&gt;" in body and "<i>paid</i>" not in body
    assert '<th scope="row" class="mono">note</th><td><span class="muted">—</span></td>' in body
    # data and context as collapsible JSON, related objects as links
    assert '<details class="json" open><summary>Data</summary>' in body and "4200" in body
    assert "<summary>Context</summary>" in body and "10.0.0.1" in body
    assert 'href="/audit?related_to=Order%3A3">Order:3</a>' in body
    assert "<dt>Integrity</dt>" not in body  # no tamper-evidence in use


def test_s3_events_page_filters_by_time() -> None:
    client = MemoryS3()
    now = now_utc()
    with AuditLog(storage=S3Storage("events", stream=str(UUID(int=1)), client=client)) as log:
        for action, age in (("new", timedelta(minutes=1)), ("old", timedelta(days=2))):
            log.write(log.prepare(action, created_at=now - age))
        dash = build_dashboard(audit_s3=log)
        try:
            status, body = _get(DashboardApp(dash), "/audit/s3", "period=24h")
        finally:
            dash.close()
    assert status == 200 and "<b>1</b> of 2 events" in body
    assert ">new<" in _rows(body) and ">old<" not in _rows(body)


def test_detail_and_list_render_tagged_change_values(tmp_path) -> None:
    from decimal import Decimal

    url = f"sqlite:///{tmp_path / 'audit.db'}"
    with AuditLog(url) as log:
        log.record(
            "invoice.changed",
            changes={
                "total": [Decimal("1.20"), Decimal("2.40")],
                "due": [None, datetime(2027, 1, 5)],
            },
        )
    dash = build_dashboard(audit_url=url)
    try:
        app = DashboardApp(dash)
        status, detail = _get(app, "/audit/1")
        list_status, listing = _get(app, "/audit")
    finally:
        dash.close()
    assert status == 200 and list_status == 200
    assert "1.20" in detail and "2.40" in detail and "2027-01-05" in detail
    assert '<span class="field">total</span>' in listing
