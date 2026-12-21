"""An S3 audit log renders as the SQL audit page does: same cards, filters, sorting, integrity."""

from __future__ import annotations

import html
import re
import threading
from datetime import timedelta
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import urlopen
from uuid import UUID, uuid4

import pytest

from firm._core.clock import now_utc
from firm.audit import AuditLog, S3Storage
from firm.audit.archive import Archive, Archiver
from firm.audit.object_store import ObjectStore
from firm.ui import build_dashboard, create_server, render
from firm.ui.app import DashboardApp, Headers, UIRequest
from tests.audit.conftest import MemoryS3

STREAM = str(UUID(int=1))
KEY = "dashboard-s3-row-and-seal-key-0123456789ab"


def _log(client, **kwargs) -> AuditLog:
    return AuditLog(storage=S3Storage("events", stream=STREAM, client=client), **kwargs)


def _get(app: DashboardApp, path: str, query: str = "", prefix: str = "") -> tuple[int, str]:
    response = app.handle(UIRequest("GET", path, query=query, prefix=prefix))
    return response.status, response.body.decode()


def test_cold_dashboard_reads_only_visible_bodies(monkeypatch):
    client = MemoryS3()
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 16)
    with _log(client) as writer:
        for i in range(80):
            writer.record(f"change.{i}", references=[("Dossier", str(i))])

    def deny(**kwargs):
        pytest.fail("read-only dashboard attempted a write")

    monkeypatch.setattr(client, "put_object", deny)
    monkeypatch.setattr(client, "delete_objects", deny)
    start = client.request_count
    with _log(client) as reader:
        dash = build_dashboard(audit_s3=reader)
        try:
            status, body = _get(DashboardApp(dash), "/audit/s3", "related_to=Dossier%3A7")
            assert status == 200 and 'href="/audit/s3/8"' in body
            assert 'href="/audit/s3/9"' not in body
            assert client.request_count - start <= 15
        finally:
            dash.close()


@pytest.fixture
def s3_dashboard_url():
    client = MemoryS3()
    log = _log(client)
    log.record("<script>unsafe</script>", subject=("Invoice", 42))
    archive = Archive(ObjectStore("archives", client=client))
    archived = archive.export_s3(log, batch_id=str(uuid4()))
    dash = build_dashboard(audit_s3=log, audit_archive=archive)
    assert dash.parts == ["audit"] and dash.audit is None
    server = create_server(dash, "127.0.0.1", 0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", archived.key
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
        dash.close()


def test_s3_page_is_the_audit_page_and_escapes(s3_dashboard_url):
    base, _ = s3_dashboard_url
    with urlopen(base + "/audit/s3") as response:
        body = response.read().decode()
    assert "&lt;script&gt;unsafe&lt;/script&gt;" in body and "<script>unsafe" not in body
    assert "1 event across 1 action." in body and '<span class="tag">S3</span>' in body
    assert 'Source</span> <span class="source-word"' in body and ">S3<" in body
    assert 'action="/audit/s3"' in body and 'href="/audit/s3/1"' in body
    assert "sort=action" in body  # the same sortable columns
    with urlopen(base + "/audit/s3/1") as response:
        detail = response.read().decode()
    assert "&lt;script&gt;unsafe&lt;/script&gt;" in detail
    assert 'class="crumb" href="/audit/s3"' in detail
    with pytest.raises(HTTPError) as caught:
        urlopen(base + "/audit/s3/99")
    assert caught.value.code == 404


def test_s3_page_filters_sorts_and_pages_like_sql(tmp_path):
    client = MemoryS3()
    log = _log(client)
    url = f"sqlite:///{tmp_path / 'audit.db'}"
    with AuditLog(url) as audit:
        for index in range(30):
            for target in (log, audit):
                target.record(
                    "invoice.paid" if index % 3 else "invoice.sent",
                    subject=("Invoice", index % 5),
                    actor=("User", index % 2),
                )
    dash_s3 = build_dashboard(audit_s3=log)
    dash_sql = build_dashboard(audit_url=url)
    try:
        apps = DashboardApp(dash_sql), DashboardApp(dash_s3)

        def ids(app, path, query):
            _, body = _get(app, path, query)
            return re.findall(r'href="/audit(?:/s3)?/(\d+)"', body)

        for query in (
            "",
            "per_page=10&page=2",
            "action=invoice.sent",
            "subject=Invoice:3",
            "actor=User:1&sort=subject&dir=asc",
            "sort=action&dir=desc&per_page=10&page=3",
            "sort=id&dir=asc&per_page=10",
            "sort=created_at&dir=asc&per_page=10&page=2",
        ):
            assert ids(apps[1], "/audit/s3", query) == ids(apps[0], "/audit", query), query
        _, body = _get(apps[1], "/audit/s3", "action=invoice.sent")
        assert "<b>1-10</b> of 10" in body
    finally:
        dash_s3.close()
        dash_sql.close()


def test_s3_integrity_strip_and_row_shields(monkeypatch):
    client = MemoryS3()
    log = _log(client, mac_key=KEY, grace=0.0, seal_batch_size=2)
    old = now_utc() - timedelta(hours=1)
    with patch("firm.audit.events.now_utc", lambda: old):
        for index in range(3):
            log.record(f"e{index}")
    log.sealer.run_once()
    log.verify(full=True)
    monkeypatch.setenv("FIRM_AUDIT_KEY", KEY)
    dash = build_dashboard(audit_s3=log)
    try:
        _, body = _get(DashboardApp(dash), "/audit/s3")
        assert 'class="integrity-word">OK<' in body
        assert body.count('class="row-status-cell"') == 3
    finally:
        dash.close()


def test_s3_only_audit_tab_lands_on_s3_with_its_query():
    dash = build_dashboard(audit_s3=_log(MemoryS3()))
    try:
        response = DashboardApp(dash).handle(
            UIRequest("GET", "/audit", query="action=x", prefix="/ops")
        )
        assert response.status == 303
        assert dict(response.headers)["Location"] == "/ops/audit/s3?action=x"
        status, body = _get(DashboardApp(dash), "/audit/s3")
        assert status == 200 and '<nav class="sub"' not in body
        assert "No audit events match." in body
    finally:
        dash.close()


def test_archive_view_batch_list_and_bad_cursors(s3_dashboard_url):
    base, key = s3_dashboard_url
    with urlopen(base + "/audit/archive?" + urlencode({"key": key})) as response:
        body = response.read().decode()
        assert "1 verified event<" in body
        assert 'Source</span> <span class="source-word"' in body and ">Archive<" in body
        assert ">Alpha<" not in body
        assert '<span class="sig unsigned"' in body
        # A batch page leads back to the list and names its batch the way the list does.
        assert '<a class="crumb" href="/audit/archive">' in body
        assert f"<h1>Batch {key.rsplit('/', 2)[-2][:8]}</h1>" in body
    with urlopen(base + "/audit/archive") as response:
        listing = response.read().decode()
        assert 'href="/audit/archive?' + urlencode({"key": key}) + '"' in listing
        assert "1 batch on this page" in listing and ">complete<" in listing
        assert 'name="key"' not in listing  # batches open from the list, not a key form
    for bad in ("continuation=bogus", "continuation=x&page=abc"):
        with pytest.raises(HTTPError) as caught:
            urlopen(base + "/audit/archive?" + bad)
        assert caught.value.code == 400


def test_cli_archive_prefix_matches_the_library_default(monkeypatch):
    # An archive written with ObjectStore's defaults must open without extra dashboard flags.
    import inspect

    from firm.ui import cli

    monkeypatch.delenv("FIRM_AUDIT_ARCHIVE_PREFIX", raising=False)
    args = cli._build_parser().parse_args(["--audit-archive-bucket", "cold"])
    assert args.audit_archive_prefix == inspect.signature(ObjectStore).parameters["prefix"].default


def test_sql_and_s3_audit_side_by_side(tmp_path):
    url = f"sqlite:///{tmp_path / 'audit.db'}"
    with AuditLog(url) as audit:
        audit.record("order.shipped", subject=("Order", 7))
    client = MemoryS3()
    log = _log(client)
    log.record("invoice.paid", subject=("Invoice", 42))
    archive = Archive(ObjectStore("archives", client=client))
    dash = build_dashboard(audit_url=url, audit_s3=log, audit_archive=archive)
    try:
        assert dash.parts == ["audit"]
        app = DashboardApp(dash)
        _, sql = _get(app, "/audit")
        assert "order.shipped" in sql and "invoice.paid" not in sql
        assert re.search(r'class="active" href="/audit" aria-current="page">Database<', sql)
        assert 'href="/audit/s3">S3<' in sql and 'href="/audit/archive">Archive<' in sql
        assert 'class="source"' not in sql
        _, s3 = _get(app, "/audit/s3")
        assert ">Alpha<" in s3 and ">Alpha<" not in sql
        assert "invoice.paid" in s3 and "order.shipped" not in s3
        assert 'aria-current="page">S3<' in s3 and 'class="source"' in s3
    finally:
        dash.close()


def test_sql_only_audit_page_has_no_source_switcher(tmp_path):
    url = f"sqlite:///{tmp_path / 'audit.db'}"
    with AuditLog(url) as audit:
        audit.record("order.shipped")
    dash = build_dashboard(audit_url=url)
    try:
        status, body = _get(DashboardApp(dash), "/audit")
        assert status == 200
        assert '<nav class="sub"' not in body and "Read an archive" not in body
    finally:
        dash.close()


def test_mounted_s3_routes_keep_prefix_theme_and_authentication():
    from firm.ui.auth import BasicAuth

    client = MemoryS3()
    log = _log(client)
    for _ in range(30):
        log.record("mounted")
    archive = Archive(ObjectStore("archives", client=client))
    archived = archive.export_s3(log, batch_id=str(uuid4()))
    dash = build_dashboard(audit_s3=log, audit_archive=archive)
    try:
        app = DashboardApp(dash)
        response = app.handle(
            UIRequest(
                "GET", "/audit/s3", prefix="/ops", headers=Headers([("Cookie", "firm_theme=dark")])
            )
        )
        assert response.status == 200
        body = response.body.decode()
        assert '<html lang="en" data-theme="dark">' in body
        assert 'href="/ops/audit/s3/30"' in body and 'action="/ops/audit/s3"' in body
        assert 'href="/ops/audit/archive">Archive<' in body
        match = re.search(r'href="/ops(/audit/s3)\?([^"]*page=2[^"]*)"', body)
        assert match is not None
        status, page_two = _get(app, match.group(1), html.unescape(match.group(2)), "/ops")
        assert status == 200 and "<b>26-30</b> of 30" in page_two
        detail = app.handle(UIRequest("GET", "/audit/s3/1", prefix="/ops"))
        assert detail.status == 200 and 'href="/ops/audit/s3"' in detail.body.decode()
        response = app.handle(
            UIRequest(
                "GET", "/audit/archive", prefix="/ops", query=urlencode({"key": archived.key})
            )
        )
        assert response.status == 200
        protected = DashboardApp(dash, authenticator=BasicAuth("ops", password="test-password"))
        for path in ("/audit", "/audit/s3", "/audit/s3/1", "/audit/archive"):
            assert protected.handle(UIRequest("GET", path)).status == 401
    finally:
        dash.close()


def test_archive_batch_list_pages_and_flags_pending_batches():
    client = MemoryS3()
    log = _log(client)
    log.record("paged")
    archive = Archive(ObjectStore("archives", client=client))
    for _ in range(26):
        archive.export_s3(log, batch_id=str(uuid4()))
    archive.store.put(f"{archive.prefix}{'f' * 8}-ffff-4fff-8fff-{'f' * 12}/input.json", b"{}")
    dash = build_dashboard(audit_archive=archive)
    try:
        app = DashboardApp(dash)
        status, first = _get(app, "/audit/archive")
        assert status == 200 and "25 batches on this page" in first
        match = re.search(r'href="(/audit/archive)\?(continuation=[^"]*)">Next', first)
        assert match is not None
        status, second = _get(app, match.group(1), html.unescape(match.group(2)))
        assert status == 200 and "2 batches on this page" in second and "Next" not in second
        assert ">pending<" in second  # the staged batch sorts last ("ffffffff…")
    finally:
        dash.close()


def _pager_links(body: str) -> dict[str, str]:
    """The archive pager's links by label (First, Previous, Next)."""
    nav = body.split('<div class="pg-pages">', 1)[1].split("</nav>", 1)[0]
    links = re.findall(r'<a class="pg step"[^>]*? href="([^"]*)">(?:<svg.*?</svg>)?(\w+)', nav)
    return {label: html.unescape(href) for href, label in links}


def test_archive_pager_walks_forward_and_back_under_a_prefix():
    client = MemoryS3()
    log = _log(client)
    log.record("paged")
    archive = Archive(ObjectStore("archives", client=client))
    for _ in range(51):  # three pages of 25
        archive.export_s3(log, batch_id=str(uuid4()))
    dash = build_dashboard(audit_archive=archive)
    try:
        app = DashboardApp(dash)

        def visit(href: str) -> tuple[str, dict[str, str], list[str]]:
            path, _, query = href.partition("?")
            status, body = _get(app, path.removeprefix("/ops"), query, prefix="/ops")
            assert status == 200
            ids = re.findall(r'<td class="mono"><a href="[^"]*" title="([^"]+)">', body)
            return body, _pager_links(body), ids

        one, links1, ids1 = visit("/ops/audit/archive")
        assert "Page 1<" in one and set(links1) == {"Next"} and len(ids1) == 25
        two, links2, ids2 = visit(links1["Next"])
        assert "Page 2<" in two and set(links2) == {"Previous", "Next"}
        assert links2["Previous"] == "/ops/audit/archive"  # Prev already is the first page
        three, links3, ids3 = visit(links2["Next"])
        assert "Page 3<" in three and set(links3) == {"First", "Previous"} and len(ids3) == 1
        assert links3["First"] == "/ops/audit/archive"
        back_two, links_back, ids_back = visit(links3["Previous"])
        assert "Page 2<" in back_two and ids_back == ids2 and links_back == links2
        _, _, ids_first = visit(links_back["Previous"])
        assert ids_first == ids1 and not set(ids1) & set(ids2) and not set(ids2) & set(ids3)
    finally:
        dash.close()


def test_archive_pager_keeps_a_bounded_trail():
    tokens = [f"t{i}" for i in range(25)]
    # Page 26 with all 25 earlier pages in its trail: only the last ARCHIVE_TRAIL are kept.
    pager = render._archive_pager(render.ROOT_URLS, 26, tokens[24], ["~", *tokens[:24]], "t25")
    nxt = parse_qs(urlsplit(pager["next"]).query)
    assert nxt["continuation"] == ["t25"] and nxt["page"] == ["27"]
    assert nxt["back"] == tokens[25 - render.ARCHIVE_TRAIL :]
    prev = parse_qs(urlsplit(pager["prev"]).query)
    assert prev["continuation"] == ["t23"] and prev["page"] == ["25"]
    assert len(prev["back"]) == render.ARCHIVE_TRAIL - 1
    assert pager["first"] == "/audit/archive"
    # Once Prev has walked the whole trail, First still leads back.
    spent = render._archive_pager(render.ROOT_URLS, 16, "t14", [], None)
    assert spent["prev"] is None and spent["next"] is None and spent["first"] == "/audit/archive"
    # A bare continuation link has no known page number; the links then carry none.
    bare = render._archive_pager(render.ROOT_URLS, None, "t3", [], "t4")
    assert "page" not in parse_qs(urlsplit(bare["next"]).query)


def test_archive_shows_recorded_row_signatures(tmp_path):
    client = MemoryS3()
    archive = Archive(ObjectStore("archives", client=client))
    with AuditLog(f"sqlite:///{tmp_path / 'signed.db'}", mac_key=KEY) as signed:
        signed.record("signed.one")
        sql_batch = archive.export_sql(signed, stream=str(UUID(int=2)), batch_id=str(uuid4()))
    s3_signed = _log(client, mac_key=KEY)
    s3_signed.record("signed.s3")
    s3_batch = archive.export_s3(s3_signed, batch_id=str(uuid4()))
    plain = AuditLog(storage=S3Storage("events", stream=str(UUID(int=3)), client=client))
    plain.record("plain.one")
    plain_batch = archive.export_s3(plain, batch_id=str(uuid4()))
    dash = build_dashboard(audit_archive=archive)
    try:
        app = DashboardApp(dash)
        for batch in (sql_batch, s3_batch):
            _, body = _get(app, "/audit/archive", urlencode({"key": batch.key}))
            assert '<span class="sig signed"' in body and "signed · key " in body
        _, body = _get(app, "/audit/archive", urlencode({"key": plain_batch.key}))
        assert '<span class="sig unsigned"' in body
        _, listing = _get(app, "/audit/archive")
        assert listing.count('<span class="sig-all">1 / 1</span>') == 2
        assert '<span class="muted">0 / 1</span>' in listing
    finally:
        dash.close()


@pytest.mark.parametrize("s3", [False, True])
def test_archive_badge_requires_acknowledgement(tmp_path, s3):
    url = f"sqlite:///{tmp_path / 'archive.db'}"
    client = MemoryS3()
    archive = Archive(ObjectStore("archives", client=client))
    with _log(client) if s3 else AuditLog(url) as log:
        log.record("first")
        log.record("second")
        worker = Archiver(log, archive, stream=STREAM)
        worker.enable()
        dash = build_dashboard(audit_s3=log) if s3 else build_dashboard(audit_url=url)
        app = DashboardApp(dash)
        base = "/audit/s3" if s3 else "/audit"
        try:
            with (
                patch.object(archive, "publish", side_effect=TimeoutError),
                pytest.raises(TimeoutError),
            ):
                worker.run_once(batch_size=1)
            assert 'title="Archived"' not in _get(app, base)[1]
            assert "Archived" not in _get(app, base + "/1")[1]
            assert ">#1</span>" in _get(app, base, "show_archived=0")[1]
            worker.run_once(batch_size=1)
            assert _get(app, base)[1].count('title="Archived"') == 1
            assert "Archived" in _get(app, base + "/1")[1]
            assert "Archived" not in _get(app, base + "/2")[1]
            checkbox = 'type="checkbox" name="show_archived" value="1"'
            assert checkbox + " checked" in _get(app, base)[1]
            status, both = _get(app, base, "show_archived=1&show_archived=0")
            assert status == 200 and ">#1</span>" in both and ">#2</span>" in both
            assert 'class="filter-actions"' in both
            assert f'<a href="{base}">Clear filters</a>' not in both  # both shown: no filter
            status, recent = _get(app, base, "show_archived=0")
            assert status == 200 and ">#2</span>" in recent and ">#1</span>" not in recent
            assert checkbox + ">" in recent
            assert "Hiding archived events checks archive membership" in recent
            assert "show_archived=0&sort=action" in html.unescape(recent)
            assert "No audit events match" in _get(app, base, "show_archived=0&action=first")[1]
            assert _get(app, base, "show_archived=maybe")[0] == 400
        finally:
            dash.close()


def test_dashboard_accepts_both_log_id_spellings(monkeypatch):
    from firm.ui.cli import _build_parser

    monkeypatch.setenv("FIRM_AUDIT_S3_LOG_ID", STREAM)
    assert _build_parser().parse_args([]).audit_s3_log_id == STREAM
    for option in ("--audit-s3-log-id", "--audit-s3-stream"):
        override = str(uuid4())
        assert _build_parser().parse_args([option, override]).audit_s3_log_id == override


def test_local_group_counters():
    with _log(MemoryS3()) as log:
        log.write_many([log.prepare("a"), log.prepare("b")])
        app = DashboardApp(build_dashboard(audit_s3=log))
        status, body = _get(app, "/audit/s3")
        assert status == 200 and "1 grouped" in body
