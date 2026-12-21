"""The audit overview: one log at a glance, for SQL tables and for an S3 log."""

from __future__ import annotations

import importlib.resources
from datetime import date, datetime, timedelta
from uuid import UUID

import pytest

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
    assert calm.count("Never verified") == 1  # the banner names itself; no second heading above it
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


# -- the verdict, per integrity state ----------------------------------------------------------

_NOW = datetime(2026, 7, 20, 12, 0, 0)
_CALM_STATS = {"events": 10, "actions": 1, "last_event_at": None}


def _status(**over: object) -> dict[str, object]:
    base: dict[str, object] = {
        "ran_at": _NOW - timedelta(minutes=5),
        "outcome": "ok",
        "ok_count": 10,
        "warning_count": 0,
        "unprotected_count": 0,
        "tampered_count": 0,
        "error_message": None,
        "last_full_coverage_at": _NOW - timedelta(hours=6),
        "newest_anchor_at": _NOW - timedelta(seconds=30),
        "anchor_configured": True,
        "unsealed_tail_count": 2,
        "unsealed_tail_oldest_at": _NOW - timedelta(seconds=30),
        "affected_identifiers": None,
        "duration_seconds": 1.2,
    }
    return base | over


_KEYED = IntegrityConfig(key_configured=True, sealing_active=True, sealing_since=None)
_STATES = {
    "ok": (_status(), _KEYED),
    "warning": (_status(warning_count=2), _KEYED),
    "error": (_status(outcome="error", error_message="unknown key_id k9"), _KEYED),
    "never_ran": (None, _KEYED),
    "not_configured": (
        None,
        IntegrityConfig(key_configured=False, sealing_active=False, sealing_since=None),
    ),
    "tampered": (
        _status(
            outcome="tampered",
            tampered_count=1,
            affected_identifiers='[{"kind": "row", "label": "row 4", "id": 4, '
            '"message": "row MAC mismatch", "verdict": "tampered"}]',
        ),
        _KEYED,
    ),
}


def _overview(name: str, seal_counts: dict | None = None) -> str:
    status, config = _STATES[name]
    state = integrity_state(status, config, now=_NOW)
    assert state.state == name
    return render.audit_overview_page(
        ["audit"],
        _CALM_STATS,
        [],
        daily=[],
        actions=[],
        seal_counts=seal_counts,
        integrity=state,
    )


@pytest.mark.parametrize("name", ["ok", "not_configured"])
def test_verdict_is_a_heading_with_its_sentence_for_every_calm_state(runtime, name) -> None:
    body = _overview(name)
    word = render._INTEGRITY_WORD[name]
    assert (
        f'<h2><span class="integrity-label">Integrity</span> <span class="integrity-word">{word}'
        in body
    )
    assert f'<p class="verdict-explain">{render._INTEGRITY_EXPLAIN[name]}</p>' in body
    assert body.count(">Integrity<") == 1  # one verdict, no second strip
    assert 'role="alert"' not in body


@pytest.mark.parametrize("name", ["warning", "error", "never_ran"])
def test_what_needs_attention_is_the_tampered_banner_in_amber(runtime, name) -> None:
    body = _overview(name)
    assert '<div class="integrity warn banner">' in body  # no role="alert": nothing is proven
    assert f'<span class="integrity-word">{render._INTEGRITY_WORD[name]}</span>' in body
    assert f'<p class="integrity-meaning">{render._INTEGRITY_EXPLAIN[name]}</p>' in body
    assert 'class="integrity-findings"' in body and "firm-audit verify</code>" in body
    assert "integrity-caution" not in body  # "keep the evidence" belongs to tampering
    assert 'class="verdict' not in body


def test_verdict_sentences_claim_only_what_the_dashboard_knows() -> None:
    # a non-full verify run rechecks only some sealed ranges; the OK sentence must not say "every"
    ok = render._INTEGRITY_EXPLAIN["ok"]
    assert ok.startswith("The last verify run found no mismatch: no event it checked")
    assert "Only a full run rechecks every sealed range" in ok and "every sealed event" not in ok
    # the key is this process's environment: "not configured" speaks of this dashboard only
    assert render._INTEGRITY_EXPLAIN["not_configured"].startswith(
        "No signing key is set for this dashboard and the log has no sealing record"
    )


def test_verdict_notes_and_causes_come_from_the_integrity_view(runtime) -> None:
    ok = _overview("ok")
    assert '<span class="fk">verified</span>' in ok and '<span class="fk">anchor</span>' in ok
    assert '<span class="fk">unsealed tail</span>' in ok  # no protection bar to show it instead
    # beside the protection bar the unsealed count is not said twice
    barred = _overview("ok", {"sealed": 7, "unsealed": 2, "unprotected": 1})
    assert "unsealed tail" not in barred and "Signed, not yet sealed" in barred
    error = _overview("error")
    assert '<span class="finding-ref">verify</span>' in error
    assert "failed: unknown key_id k9" in error and "verified" in error
    assert "set FIRM_AUDIT_KEY to enable tamper-evidence" in _overview("not_configured")


def test_tampered_verdict_keeps_the_full_alert(runtime) -> None:
    body = _overview("tampered", {"sealed": 7, "unsealed": 2, "unprotected": 1})
    assert 'role="alert"' in body and "TAMPERED" in body
    assert 'href="/audit/4">row 4</a>' in body and "row MAC mismatch" in body
    assert "firm-audit verify --full" in body and "read the runbook" in body
    assert '<div class="statebar seal plain"' in body
    assert "verdict-explain" not in body  # the banner's own sentence and findings say it


def test_overview_templates_word_no_verdict_of_their_own() -> None:
    templates = importlib.resources.files("firm.ui").joinpath("templates")
    for name in ("audit_overview.html", "components/IntegrityVerdict.jinja"):
        text = templates.joinpath(name).read_text().lower()
        for phrase in ("verified", "intact", "nothing was changed", "matched", "unchanged"):
            assert phrase not in text, (name, phrase)


# -- day columns and archive facts -------------------------------------------------------------


def test_day_columns_link_to_that_days_events() -> None:
    days = [{"day": date(2026, 12, 19), "count": 2}, {"day": date(2026, 12, 20), "count": 1}]
    body = render.audit_overview_page(
        ["audit"], _CALM_STATS, [], daily=days, actions=[], base="/audit/s3"
    )
    assert 'href="/audit/s3?period=2026-12-19" title="19 December: 2 events"' in body
    assert 'aria-label="20 December: 1 event"' in body
    assert "<span>Sat 19</span><span>Today</span>" in body
    assert 'role="img"' not in body  # the columns are links now, not one picture


def test_archive_facts_on_a_sql_overview(tmp_path) -> None:
    from firm.audit.archive import Archive
    from firm.audit.object_store import ObjectStore
    from firm.audit.sql_archive import SQLArchiver

    url = f"sqlite:///{tmp_path / 'audit.db'}"
    archive = Archive(ObjectStore("archives", client=MemoryS3()))
    with AuditLog(url) as log:
        for _ in range(3):
            log.record("a")
        worker = SQLArchiver(log, archive, stream=str(UUID(int=1)))
        worker.enable()
        worker.run_once()
        log.record("b")
    dash = build_dashboard(audit_url=url, audit_archive=archive)
    try:
        status, body, _ = _get(DashboardApp(dash), "/audit/overview")
    finally:
        dash.close()
    assert status == 200
    facts = body.split('<section class="archive-facts">', 1)[1].split("</section>", 1)[0]
    assert '<span class="k">Archived</span><span class="v tnum">3 of 4</span>' in facts
    assert '<span class="k">Not yet archived</span><span class="v tnum">1</span>' in facts
    assert '<span class="k">Batches in progress</span><span class="v tnum">0</span>' in facts
    assert 'href="/audit/archive">Open archive' in facts
    assert "Retention" not in body  # no retention is configured anywhere the dashboard can read


def test_archive_facts_left_out_without_an_archive_and_on_s3(tmp_path) -> None:
    url = f"sqlite:///{tmp_path / 'audit.db'}"
    with AuditLog(url) as log:
        log.record("a")
    dash = build_dashboard(audit_url=url)
    try:
        _, body, _ = _get(DashboardApp(dash), "/audit/overview")
    finally:
        dash.close()
    assert "archive-facts" not in body
    hidden = render.audit_overview_page(
        ["audit"],
        _CALM_STATS,
        [],
        daily=[],
        actions=[],
        archive_counts={"events": 9, "archived": None, "unarchived": None, "pending_batches": 2},
    )
    assert '<span class="v tnum">2</span>' in hidden and "Archived share not shown" in hidden
    assert ">Archived<" not in hidden


# -- archive view ------------------------------------------------------------------------------


def test_archive_list_names_the_source_and_flags_batches_that_need_a_hand() -> None:
    from types import SimpleNamespace

    store = SimpleNamespace(bucket="cold", prefix="firm-audit/", endpoint_url="injected")
    batch = {"min_created_at": None, "max_created_at": None}
    batches = [
        batch
        | {"batch_id": "a" * 36, "manifest_key": "k/a/manifest.json", "status": "complete"}
        | {"count": 2, "signed": 2, "sources": ["s3", "sql"]},
        batch | {"batch_id": "b" * 36, "manifest_key": None, "status": "pending"},
        batch | {"batch_id": "c" * 36, "manifest_key": "k/c/manifest.json", "status": "unreadable"},
    ]
    body = render.archive_page(["audit"], [], "", SimpleNamespace(store=store), batches=batches)
    assert '<th scope="col">From</th>' in body and '<td class="secondary">S3 + SQL</td>' in body
    assert "<b>1 batch is pending and 1 batch cannot be read on this page.</b>" in body
    assert "firm-audit archive resume" in body
    calm = render.archive_page(["audit"], [], "", SimpleNamespace(store=store), batches=batches[:1])
    assert "archive-attn" not in calm
    # the forward-only pager is unchanged
    assert "3 batches on this page" in body and "1 batch on this page" in calm
