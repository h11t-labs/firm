"""The queue tab's pages rendered from plain data: overview attention list, job rows, pager."""

from __future__ import annotations

from datetime import timedelta

from firm._core.clock import now_utc
from firm.ui import render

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
