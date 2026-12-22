"""Browser regression coverage run against built distributions in release CI."""

from threading import Thread

import pytest

from firm.audit import AuditLog, S3Storage
from firm.cache import S3Cache
from firm.channel import S3Channel
from firm.queue import S3Queue, job
from firm.ui import build_dashboard
from firm.ui.server import create_server
from tests.audit.conftest import MemoryS3


def test_s3_mobile_controls_and_settings():
    browser_api = pytest.importorskip("playwright.sync_api")
    client = MemoryS3()
    queue = S3Queue("objects", client=client)
    queue.enqueue(job()(lambda: None))
    queue.fail(queue.claim())
    storage = S3Storage("objects", log_id="00000000-0000-0000-0000-000000000001", client=client)
    with AuditLog(storage=storage) as audit:
        audit.record("browser.test")
        dash = build_dashboard(
            queue_s3=queue,
            cache_s3=S3Cache("objects", client=client),
            channel_s3=S3Channel("objects", client=client),
            audit_s3=audit,
        )
        with create_server(dash, "127.0.0.1", 0) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                root = f"http://127.0.0.1:{server.server_port}"
                with browser_api.sync_playwright() as driver:
                    browser = driver.chromium.launch()
                    page = browser.new_page(viewport={"width": 390, "height": 844})
                    page.set_default_timeout(5000)
                    page.goto(root)
                    assert "1 failed job on latest page" in page.locator("body").inner_text()
                    for kind in ("queue", "cache", "channels"):
                        url = f"{root}/s3/{kind}"
                        page.goto(url)
                        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
                        for button in page.locator(".storage-controls button").all():
                            box = button.bounding_box()
                            assert box and 0 <= box["x"] <= 390 - box["width"]
                        for action in ("theme", "refresh"):
                            page.get_by_text("Calculate totals (full scan)").click()
                            page.wait_for_url(url + "/summary")
                            if action == "theme":
                                page.locator(".theme-toggle button").click()
                            else:
                                page.locator(".chrome summary").click()
                                page.locator(".chrome .dropdown-opt").first.click()
                            page.wait_for_url(url)
                            assert page.locator("h1").is_visible()
                    page.set_viewport_size({"width": 1280, "height": 800})
                    page.goto(root + "/s3/queue")
                    for label in ("Pause", "Resume", "Retry"):
                        page.get_by_role("button", name=label, exact=True).click()
                        page.wait_for_load_state()
                    assert queue.size() == 1 and not queue.paused()
                    browser.close()
            finally:
                server.shutdown()
                thread.join()
                dash.close()
