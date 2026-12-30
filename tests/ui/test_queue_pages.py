"""The queue tab's pages rendered from plain data: overview attention list, job rows, pager."""

from __future__ import annotations

from datetime import timedelta
from urllib.parse import urlencode

from sqlalchemy import func, insert, select

from firm._core.clock import now_utc
from firm._core.config import Runtime
from firm.queue import schema
from firm.ui import render
from firm.ui.app import DashboardApp, Headers, UIRequest
from firm.ui.context import Dashboard

PARTS = ["queue"]


def _process(name: str, *, alive: bool) -> dict:
    return {
        "id": 1,
        "kind": "worker",
        "name": name,
        "pid": 4242,
        "hostname": "testhost",
        "last_heartbeat_at": now_utc() - timedelta(minutes=0 if alive else 15),
        "age": 0.0 if alive else 900.0,
        "alive": alive,
    }


def _queue(name: str, *, size: int = 0, paused: bool = False) -> dict:
    return {"name": name, "size": size, "latency": 600.0 if size else 0.0, "paused": paused}


def test_overview_lists_what_needs_attention_with_its_action() -> None:
    body = render.overview_page(
        PARTS,
        {"failed": 3, "ready": 10, "finished": 5},
        [_queue("billing", size=7, paused=True), _queue("default", size=3)],
        [_process("worker-1", alive=True), _process("worker-2", alive=False)],
        [],
    )
    assert "3 items" in body
    assert "<b>3 failed jobs</b>" in body
    assert "<b>billing is paused</b>" in body
    assert "7 jobs waiting, oldest for 10m" in body
    assert 'action="/queue/billing/resume"' in body
    assert "<b>worker-2 stopped responding</b>" in body
    assert "default is paused" not in body


def test_overview_groups_several_stale_processes_into_one_item() -> None:
    body = render.overview_page(
        PARTS, {}, [], [_process("w1", alive=False), _process("w2", alive=False)], []
    )
    assert "<b>2 processes stopped responding</b>" in body
    assert "1 item<" in body
    assert "0 alive · 2 stale" in body


def test_overview_is_calm_when_nothing_needs_attention() -> None:
    body = render.overview_page(
        PARTS, {"ready": 2}, [_queue("default", size=2)], [_process("w1", alive=True)], []
    )
    assert "Nothing needs attention" in body
    assert 'class="attn"' not in body


def test_overview_escapes_a_hostile_queue_name() -> None:
    body = render.overview_page(PARTS, {}, [_queue("<script>x</script>", paused=True)], [], [])
    assert "<script>x</script>" not in body
    assert "&lt;script&gt;x&lt;/script&gt; is paused" in body


def test_overview_shows_the_storage_tag_and_semantic_structure() -> None:
    body = render.overview_page(PARTS, {}, [], [], [], backend=render.backend_label("postgresql"))
    assert '<span class="tag">PostgreSQL</span>' in body
    assert '<html lang="en"' in body
    assert "<main>" in body
    assert 'aria-current="page">Overview</a>' in body  # the sub-nav leads with the overview


def test_failed_job_row_shows_the_exception_and_message() -> None:
    job = {
        "id": 7,
        "queue_name": "default",
        "class_name": "app.task",
        "priority": 0,
        "attempts": 2,
        "ts": now_utc(),
        "error": "Traceback (most recent call last):\n  ...\n"
        "smtplib.SMTPRecipientsRefused: 550 <b>",
    }
    body = render.jobs_page(PARTS, "failed", [job], 1, 50, {"failed": 1})
    assert "<b>SMTPRecipientsRefused</b> 550 &lt;b&gt;" in body  # name without module, escaped
    assert '<th scope="col"' in body
    assert '<th scope="row"' in body
    assert "1 failed job." in body


def test_error_view_handles_missing_and_messageless_errors() -> None:
    assert render._error_view(None) is None
    assert render._error_view("  \n") is None
    # An indented continuation line is skipped: the exception line above it is the one shown.
    assert render._error_view("ValueError: bad\n  hint: try again later") == {
        "name": "ValueError",
        "message": "bad",
        "title": "ValueError: bad",
    }
    # Nothing that looks like an exception line: the last line whole, with no name.
    assert render._error_view("worker lost\nhint: restart it") == {
        "name": "",
        "message": "hint: restart it",
        "title": "hint: restart it",
    }
    assert render._error_view("KeyboardInterrupt") == {
        "name": "KeyboardInterrupt",
        "message": "",
        "title": "KeyboardInterrupt",
    }


def test_page_window_lists_short_ranges_and_gaps_long_ones() -> None:
    assert render._page_window(1, 1) == [1]
    assert render._page_window(3, 7) == [1, 2, 3, 4, 5, 6, 7]
    assert render._page_window(1, 30) == [1, 2, None, 30]
    assert render._page_window(15, 30) == [1, None, 14, 15, 16, None, 30]
    assert render._page_window(30, 30) == [1, None, 29, 30]


# -- job lists: filters, bulk actions; overview chart; job detail ---------------------------------

GATEWAY = "Traceback (most recent call last):\n  ...\napp.errors.GatewayTimeout: no answer in 30s\n"
SMTP = "Traceback (most recent call last):\n  ...\nsmtplib.SMTPRecipientsRefused: 550 refused\n"


def _failed(runtime, *, queue: str, class_name: str, error: str) -> int:
    """A failed job on ``queue`` (the shared seeder only makes ``default``/``app.task`` ones)."""
    with runtime.engine.begin() as conn:
        job_id = conn.execute(
            insert(schema.jobs).values(queue_name=queue, class_name=class_name)
        ).inserted_primary_key[0]
        conn.execute(insert(schema.failed_executions).values(job_id=job_id, error=error))
    return job_id


def _failures(runtime) -> dict[str, int]:
    return {
        "charge1": _failed(runtime, queue="billing", class_name="app.Charge", error=GATEWAY),
        "charge2": _failed(runtime, queue="default", class_name="app.Charge", error=GATEWAY),
        "mail": _failed(runtime, queue="mailers", class_name="app.SendWelcome", error=SMTP),
    }


def _app_get(dashboard, path: str, query: str = "") -> tuple[int, str]:
    response = DashboardApp(dashboard).handle(UIRequest("GET", path, query=query))
    return response.status, response.body.decode()


def _app_post(dashboard, path: str, fields: list[tuple[str, str]], origin: str = ""):
    headers = [("Host", "app.example")] + ([("Origin", origin)] if origin else [])
    request = UIRequest("POST", path, headers=Headers(headers), body=urlencode(fields).encode())
    return DashboardApp(dashboard).handle(request)


def _failed_ids(runtime) -> set[int]:
    with runtime.engine.connect() as conn:
        return {r[0] for r in conn.execute(select(schema.failed_executions.c.job_id))}


def test_failed_list_has_a_filter_bar_with_menus_and_counts(dashboard, runtime) -> None:
    _failures(runtime)
    status, body = _app_get(dashboard, "/jobs", "state=failed")
    assert status == 200
    assert 'role="search"' in body and 'name="q"' in body
    assert 'placeholder="Search job class"' in body
    # one menu per filter, each value linking to the narrowed list with what it would leave
    assert '<summary class="btn">Error' in body and '<summary class="btn">Queue' in body
    assert 'href="/jobs?state=failed&error=GatewayTimeout"' in body
    assert (
        '<span class="name" title="GatewayTimeout">GatewayTimeout</span><span class="n">2</span>'
        in body
    )
    assert 'href="/jobs?state=failed&queue=billing"' in body
    assert 'href="/jobs?state=failed&class=app.Charge"' in body
    assert "&amp;amp;" not in body  # hrefs reach the page escaped once
    assert "<b>3</b> failed jobs</span>" in body and "Clear filters" not in body


def test_filters_narrow_the_list_and_show_as_removable_chips(dashboard, runtime) -> None:
    ids = _failures(runtime)
    _, body = _app_get(dashboard, "/jobs", "state=failed&error=GatewayTimeout&queue=default")
    assert f'href="/job/{ids["charge2"]}?queue=default"' in body
    assert f'href="/job/{ids["charge1"]}' not in body and f'href="/job/{ids["mail"]}' not in body
    assert '<b>1</b> of 3 jobs · <a href="/jobs?state=failed">Clear filters</a>' in body
    # each chip removes its own filter and keeps the other
    assert (
        'href="/jobs?state=failed&queue=default" title="Remove this filter"><span class="k">error'
        in body
    )
    assert (
        'href="/jobs?state=failed&error=GatewayTimeout" title="Remove this filter">'
        '<span class="k">queue' in body
    )
    # the search form carries the active filters along
    assert '<input type="hidden" name="error" value="GatewayTimeout">' in body
    assert '<input type="hidden" name="queue" value="default">' in body
    _, searched = _app_get(dashboard, "/jobs", "state=failed&q=welcome")
    assert f'href="/job/{ids["mail"]}"' in searched and "<b>1</b> of 3 jobs" in searched
    assert '<span class="k">search</span> welcome' in searched
    _, none = _app_get(dashboard, "/jobs", "state=failed&class=app.Nope")
    assert "No jobs match these filters." in none
    # an active value outside the menu still shows, marked as the current choice
    assert '<span class="name mono" title="app.Nope">app.Nope</span>' in none


def test_the_queue_parameter_keeps_working_for_other_states(dashboard, seed) -> None:
    seed.ready(queue="mailers")
    seed.ready(queue="default")
    _, body = _app_get(dashboard, "/jobs", "state=ready&queue=mailers")
    assert "<b>1</b> of 2 jobs" in body
    assert 'name="error"' not in body and '<summary class="btn">Error' not in body
    assert 'type="checkbox"' not in body and 'id="bulk"' not in body  # no bulk actions here


def test_failed_rows_carry_checkboxes_for_the_bulk_form(dashboard, runtime) -> None:
    ids = _failures(runtime)
    _, body = _app_get(dashboard, "/jobs", "state=failed")
    assert '<form id="bulk" method="post" action="/jobs/retry">' in body
    assert f'<input type="checkbox" name="job" value="{ids["mail"]}" form="bulk">' in body
    assert 'class="fixed jobs selectable"' in body
    assert (
        'formaction="/jobs/discard" name="scope" value="selected" onclick="return confirm(' in body
    )
    assert 'formaction="/jobs/retry" name="scope" value="selected">Retry selected' in body
    assert 'action="/failed/retry-all"' in body  # unfiltered: the existing retry-all
    assert 'value="matching"' not in body
    _, filtered = _app_get(dashboard, "/jobs", "state=failed&error=GatewayTimeout")
    assert "Discard all 2 matching" in filtered and "Retry all 2 matching" in filtered
    assert '<input type="hidden" name="error" value="GatewayTimeout">' in filtered
    assert 'action="/failed/retry-all"' not in filtered


def test_bulk_retry_of_the_selected_rows(dashboard, runtime) -> None:
    ids = _failures(runtime)
    response = _app_post(
        dashboard,
        "/jobs/retry",
        [
            ("state", "failed"),
            ("scope", "selected"),
            ("job", str(ids["charge1"])),
            ("job", str(ids["mail"])),
            ("job", "not-a-number"),
            ("return", "/jobs?state=failed&queue=billing"),
        ],
    )
    assert response.status == 303
    assert ("Location", "/jobs?state=failed&queue=billing") in response.headers
    assert _failed_ids(runtime) == {ids["charge2"]}


def test_bulk_discard_of_the_selected_rows_skips_jobs_that_are_no_longer_failed(
    dashboard, runtime, seed
) -> None:
    ids = _failures(runtime)
    ready = seed.ready()
    response = _app_post(
        dashboard,
        "/jobs/discard",
        [
            ("state", "failed"),
            ("scope", "selected"),
            ("job", str(ids["mail"])),
            ("job", str(ready)),
        ],
    )
    assert response.status == 303
    assert ("Location", "/jobs?state=failed") in response.headers
    assert _failed_ids(runtime) == {ids["charge1"], ids["charge2"]}
    with runtime.engine.connect() as conn:
        jobs = conn.execute(select(func.count()).select_from(schema.jobs)).scalar()
    assert jobs == 3  # the ready job survived; only the failed one went


def test_bulk_discard_of_all_matching_leaves_the_rest(dashboard, runtime) -> None:
    ids = _failures(runtime)
    response = _app_post(
        dashboard,
        "/jobs/discard",
        [("state", "failed"), ("scope", "matching"), ("error", "GatewayTimeout")],
    )
    assert response.status == 303
    assert _failed_ids(runtime) == {ids["mail"]}


def test_bulk_retry_of_all_matching_walks_every_match(dashboard, runtime) -> None:
    ids = _failures(runtime)
    response = _app_post(
        dashboard,
        "/jobs/retry",
        [("state", "failed"), ("scope", "matching"), ("class", "app.Charge")],
    )
    assert response.status == 303
    assert _failed_ids(runtime) == {ids["mail"]}


def test_bulk_discard_leaves_alone_what_failed_after_the_page_was_drawn(dashboard, runtime) -> None:
    ids = _failures(runtime)
    with runtime.engine.connect() as conn:
        mark = conn.execute(
            select(schema.failed_executions.c.id).where(
                schema.failed_executions.c.job_id == ids["charge1"]
            )
        ).scalar()
    fields = [("state", "failed"), ("scope", "matching"), ("error", "GatewayTimeout")]
    page = DashboardApp(dashboard).handle(
        UIRequest("GET", "/jobs", query="state=failed", headers=Headers())
    )
    assert b'name="failed_upto"' in page.body
    _app_post(dashboard, "/jobs/discard", [*fields, ("failed_upto", str(mark))])
    assert _failed_ids(runtime) == {ids["charge2"], ids["mail"]}


def test_a_row_action_returns_to_the_list_it_came_from(dashboard, runtime) -> None:
    ids = _failures(runtime)
    back = "/jobs?state=failed&class=app.Charge&page=2"
    response = _app_post(dashboard, f"/job/{ids['charge1']}/retry", [("return", back)])
    assert ("Location", back) in response.headers
    for unsafe in ("//evil.example", "/\t/evil.example", "/a\r\nX: y"):
        response = _app_post(dashboard, f"/job/{ids['charge2']}/retry", [("return", unsafe)])
        assert ("Location", "/") in response.headers


def test_a_failed_row_names_the_exception_not_a_line_of_its_message() -> None:
    error = (
        "Traceback (most recent call last):\n  ...\n"
        "psycopg.errors.UniqueViolation: duplicate key\nDETAIL:  Key (id)=(1) already exists.\n"
    )
    view = render._error_view(error)
    assert view is not None
    assert (view["name"], view["message"]) == ("UniqueViolation", "duplicate key")


def test_the_refresh_waits_for_ticked_rows_only_where_there_are_any(dashboard, runtime) -> None:
    _failures(runtime)
    app = DashboardApp(dashboard)
    failed = app.handle(UIRequest("GET", "/jobs", query="state=failed", headers=Headers())).body
    ready = app.handle(UIRequest("GET", "/jobs", query="state=ready", headers=Headers())).body
    meta = b'<meta http-equiv="refresh" content="10">'
    assert b"<noscript>" + meta + b"</noscript>" in failed and b"location.reload()" in failed
    assert meta in ready and b"<script" not in ready


def test_ids_too_long_to_parse_are_not_found(dashboard) -> None:
    response = DashboardApp(dashboard).handle(
        UIRequest("GET", "/job/" + "9" * 5000, headers=Headers())
    )
    assert response.status == 404


def test_all_matching_without_a_filter_is_refused(dashboard, runtime) -> None:
    ids = _failures(runtime)
    for path in ("/jobs/discard", "/jobs/retry"):
        response = _app_post(
            dashboard, path, [("state", "failed"), ("scope", "matching"), ("error", "  ")]
        )
        assert response.status == 400
    assert _failed_ids(runtime) == set(ids.values())


def test_bulk_actions_refuse_other_states_cross_origin_and_open_redirects(
    dashboard, runtime
) -> None:
    ids = _failures(runtime)
    one = [("scope", "selected"), ("job", str(ids["mail"]))]
    assert _app_post(dashboard, "/jobs/discard", [("state", "ready"), *one]).status == 400
    crossed = _app_post(
        dashboard, "/jobs/discard", [("state", "failed"), *one], origin="http://evil.example"
    )
    assert crossed.status == 403
    assert _failed_ids(runtime) == set(ids.values())
    response = _app_post(
        dashboard, "/jobs/retry", [("state", "failed"), *one, ("return", "//evil.example/")]
    )
    assert ("Location", "/") in response.headers


def test_overview_charts_finished_and_failed_jobs_per_hour(dashboard, runtime, seed) -> None:
    _failures(runtime)
    seed.finished()
    _, body = _app_get(dashboard, "/queue")
    assert "<h2>Last 24 hours</h2>" in body
    assert '1 finished · <span class="text-danger">3 failed</span>' in body
    assert body.count('<i style="--h:') == 24  # one finished bar per hour
    assert body.count('<i class="fail" style="--h:') == 1  # failures only where there were any
    assert "the last hour: 1 finished, 3 failed" in body


def test_overview_chart_columns_scale_to_the_busiest_hour() -> None:
    hourly = [{"finished": 0, "failed": 0}] * 22 + [
        {"finished": 3, "failed": 1},
        {"finished": 1, "failed": 0},
    ]
    body = render.overview_page(PARTS, {}, [], [], [], hourly=hourly)
    assert '<i class="fail" style="--h:25%"></i><i style="--h:75%"></i>' in body
    assert '4 finished · <span class="">1 failed</span>' not in body
    assert "4 finished · " in body and "1 failed" in body


def test_job_detail_shows_the_exception_and_folds_the_traceback(dashboard, runtime) -> None:
    ids = _failures(runtime)
    status, body = _app_get(dashboard, f"/job/{ids['mail']}")
    assert status == 200
    assert '<span class="tag">SQLite</span>' in body
    assert '<p class="exc"><b>SMTPRecipientsRefused</b> 550 refused</p>' in body
    assert '<details class="trace"><summary>' in body and "Traceback</summary><pre>" in body
    assert 'action="/job/{}/retry"><button>'.format(ids["mail"]) in body
    assert '<button class="danger">' in body
    assert '<span class="mono" title="app.SendWelcome">app.SendWelcome</span> on' in body


def test_unregistered_concurrency_retry_reports_skipped_jobs(
    dashboard: Dashboard, runtime: Runtime
) -> None:
    from sqlalchemy import update

    from firm.ui.cli import _build_parser

    assert _build_parser().parse_args(["--import", "myapp.jobs"]).imports == ["myapp.jobs"]
    ident = _failures(runtime)["mail"]
    with runtime.engine.begin() as conn:
        conn.execute(
            update(schema.jobs).where(schema.jobs.c.id == ident).values(concurrency_key="shared")
        )
    for path in [f"/job/{ident}/retry", "/jobs/retry", "/failed/retry-all"]:
        response = _app_post(dashboard, path, [("state", "failed"), ("job", str(ident))])
        assert response.status == 409 and b"--import" in response.body
        assert ident in _failed_ids(runtime)
