"""Opt-in million-event cold-read regression. No bucket or network required.

FIRM_AUDIT_SCALE=1 uv run pytest -s tests/audit/test_s3_scale.py
Bulk-load unique canonical payloads into a temporary random-access file. Page
coordinates, ETags, postings, catalog and lookup keys use the production codecs.
This measures reader requests, not SDK latency or writer throughput.
"""

from __future__ import annotations

import io
import json
import os
import tracemalloc
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from firm._core.clock import now_utc
from firm.audit import AuditLog, S3Storage
from firm.audit.archive.store import fingerprint, row_entry
from firm.audit.event_format import canonical
from firm.audit.storage.s3.catalog import _WIDTH, _key, segment
from firm.audit.storage.s3.journal import BATCH_SIZE, EventRef, project
from firm.ui import build_dashboard
from firm.ui.app import DashboardApp
from tests.audit.conftest import MemoryS3
from tests.ui.test_s3_audit import _get

STREAM = "00000000-0000-0000-0000-000000000001"
N = 1_000_000


class Bucket(MemoryS3):
    """The payload file is indexed by the numeric fixture ULID."""

    def __init__(self, path: Path) -> None:
        super().__init__()
        from array import array

        self.offsets = array("Q", [0])
        self.path = path
        self.downloaded = 0

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        key = kwargs["Key"]
        if "/events/" in key:
            i = int(key[-31:-5])
            with self.path.open("rb") as f:
                f.seek(self.offsets[i - 1])
                data = f.read(self.offsets[i] - self.offsets[i - 1])
            with self.lock:
                self.request_count += 1
                self.downloaded += len(data)
            return {"Body": io.BytesIO(data), "ETag": self._etag(data), "VersionId": "1"}
        result = super().get_object(**kwargs)
        with self.lock:
            self.downloaded += result["Body"].getbuffer().nbytes
        return result

    def list_objects_v2(self, **kwargs: Any) -> dict[str, Any]:
        assert not kwargs["Prefix"].endswith("/events/"), "cold query scanned all bodies"
        return super().list_objects_v2(**kwargs)


def _seed(client: Bucket) -> None:
    with (
        AuditLog(storage=S3Storage("events", stream=STREAM, client=client)) as writer,
        client.path.open("wb") as file,
    ):
        journal = writer.storage.journal
        base = now_utc() - timedelta(seconds=N)
        template = json.loads(
            writer.prepare(
                "changed",
                subject=("Document", 1),
                actor=("User", 1),
                references=[("Dossier", "placeholder")],
            ).body
        )
        # Keep only prefixes actually listed in the benchmark. Construct every
        # posting, but avoid keeping millions of unrelated keys in test memory.
        selected = {
            journal.route("object", "Dossier", "0"),
            journal.route("subject", "Document", "900000"),
        }
        shards: dict[int, dict[str, Any]] = {}
        for start in range(0, N, BATCH_SIZE):
            n = start // BATCH_SIZE
            page = []
            routes: set[str] = set()
            for i in range(start + 1, min(N, start + BATCH_SIZE) + 1):
                uid = f"{i:026}"
                row = dict(
                    template,
                    subject_id=str(i),
                    actor_id=str(i % 1000),
                    context=template["context"].replace("placeholder", str(i % 10000)),
                    entry_id=uid,
                    created_at=(base + timedelta(seconds=i)).isoformat(timespec="microseconds"),
                )
                raw = canonical(row)
                file.write(raw)
                client.offsets.append(file.tell())
                values = project(row)
                token = fingerprint(row_entry("s3", STREAM, {**row, "id": i}))
                page.append(EventRef(i, uid, client._etag(raw), "1", values, token))
                routes.update(journal.routes(values) & selected)
            journal.publish_routes(n, routes)
            assert journal.replace(n, page, None)
            if start + BATCH_SIZE < N:
                tag = client._etag(client.objects["events", journal._page(n)][0])
                closed = segment(journal, n, page, tag)
                assert closed
                summary, markers = closed
                for key in markers:
                    if key.rsplit("/", 1)[0] + "/" in selected:
                        journal.store.ensure_marker(key)
                shards.setdefault(n // _WIDTH, {})[str(n)] = summary
        for shard, items in shards.items():
            journal.store.put(_key(journal, shard), canonical(items))
        journal._advance((N - 1) // BATCH_SIZE)


@pytest.mark.skipif(os.getenv("FIRM_AUDIT_SCALE") != "1", reason="opt-in million event fixture")
def test_million(tmp_path: Path) -> None:
    client = Bucket(tmp_path / "events.bin")
    _seed(client)
    print("events", len(client.offsets) - 1, client.path.stat().st_size, flush=True)
    for name, budget in (
        ("get", 3),
        ("subject", 8),
        ("recent", 30),
        ("action", 35),
        ("related", 35),
        ("dashboard", 40),
        ("unarchived", 40),
        ("filtered", 50),
        ("retention", 15),
    ):
        start = client.request_count
        client.downloaded = 0
        tracemalloc.start()
        try:
            with AuditLog(storage=S3Storage("events", stream=STREAM, client=client)) as reader:
                if name == "get":
                    assert reader.get(900000)["id"] == 900000
                elif name == "subject":
                    assert [e["id"] for e in reader.history(subject=("Document", 900000))] == [
                        900000
                    ]
                elif name == "retention":
                    reader.max_age = 2 * N
                    assert reader.retention.run_once() == 0
                elif name in {"dashboard", "filtered", "unarchived"}:
                    dash = build_dashboard(audit_s3=reader)
                    try:
                        status, html = _get(
                            DashboardApp(dash),
                            "/audit/s3",
                            {
                                "filtered": "related_to=Dossier%3A0",
                                "unarchived": "show_archived=0",
                            }.get(name, ""),
                        )
                        assert status == 200 and 'href="/audit/s3/1000000"' in html
                        assert ('href="/audit/s3/960000"' in html) == (name == "filtered")
                    finally:
                        dash.close()
                else:
                    filters = (
                        {"related_to": ("Dossier", 0)}
                        if name == "related"
                        else {"action": "changed"}
                        if name == "action"
                        else {}
                    )
                    step = 10000 if name == "related" else 1
                    assert [e["id"] for e in reader.history(limit=25, **filters)] == [
                        N - i * step for i in range(25)
                    ]
            requests = client.request_count - start
            peak = tracemalloc.get_traced_memory()[1]
            print(name, requests, "GET bytes", client.downloaded, "peak bytes", peak, flush=True)
            assert peak < 128 * 1024**2
            assert requests <= budget
        finally:
            tracemalloc.stop()
