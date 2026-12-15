"""The S3 sealer's work per poll follows new events, not the length of the history."""

from __future__ import annotations

import json
from collections import Counter
from datetime import timedelta
from unittest.mock import patch

import pytest

from firm._core.clock import now_utc
from firm.audit import AuditLog, S3Storage
from firm.audit.storage.s3.codec import decode_row
from firm.audit.storage.s3.store import S3View
from tests.audit.conftest import MemoryS3

KEY = "s3-sealing-row-and-seal-secret-0123456789"
STREAM = "00000000-0000-0000-0000-000000000001"


class CountingS3(MemoryS3):
    """Counts reads per operation and folder of the stream."""

    def __init__(self) -> None:
        super().__init__()
        self.calls: Counter[tuple[str, str]] = Counter()

    def get_object(self, **kwargs):
        self.calls["GET", kwargs["Key"].split(f"{STREAM}/")[1].split("/")[0]] += 1
        return super().get_object(**kwargs)

    def list_objects_v2(self, **kwargs):
        self.calls["LIST", kwargs["Prefix"].split(f"{STREAM}/")[1].split("/")[0]] += 1
        return super().list_objects_v2(**kwargs)


@pytest.fixture
def client() -> CountingS3:
    return CountingS3()


def _log(client, **kwargs) -> AuditLog:
    return AuditLog(
        storage=S3Storage("events", stream=STREAM, client=client),
        **{"mac_key": KEY, "grace": 0.0, **kwargs},
    )


def _seal_objects(client) -> list[str]:
    return sorted(
        key
        for (_, key), versions in client.objects.items()
        if "/seals/s-" in key and versions[-1] is not None
    )


def _poll(client, log: AuditLog) -> tuple[int, Counter[tuple[str, str]]]:
    client.calls.clear()
    return log.sealer.run_once(), client.calls.copy()


@pytest.mark.parametrize("anchored", [False, True])
def test_poll_cost_does_not_grow_with_history(client, monkeypatch, tmp_path, anchored):
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 8)
    anchor = {"anchor_path": str(tmp_path / "anchor")} if anchored else {}
    costs = {}
    with _log(client, **anchor) as log:
        for count in range(1, 202):
            log.record("event")
            sealed, busy = _poll(client, log)
            assert sealed == 1
            if count in {17, 201}:  # the same position within a page, at 10 times the history
                sealed, idle = _poll(client, log)
                assert sealed == 0
                costs[count] = (busy, idle)
        assert len(_seal_objects(client)) == 201
        assert costs[17] == costs[201]
        busy, idle = costs[201]
        assert busy["GET", "seals"] <= 1 and idle["GET", "seals"] <= 1
        assert busy["GET", "events"] == 1 and idle["GET", "events"] == 0
        assert log.verify(full=True).outcome == "ok"


def test_a_restarted_sealer_reads_only_checkpoints(client):
    with _log(client) as log:
        for _ in range(20):
            log.record("event")
            log.sealer.run_once()
    with _log(client) as restarted:
        assert _poll(client, restarted)[1]["GET", "seals"] == 2  # activation and newest seal
        assert _poll(client, restarted)[1]["GET", "seals"] == 0


def test_sealer_notices_records_changed_by_others(client):
    errors: list[BaseException] = []
    with _log(client, max_age=3600.0, on_error=errors.append) as log, _log(client) as other:
        for writer in (log, other, log):
            writer.write(writer.prepare("old", created_at=now_utc() - timedelta(hours=2)))
            with patch("firm.audit.sealing.now_utc", lambda: now_utc() - timedelta(hours=1)):
                assert writer.sealer.run_once() == 1
        assert log.retention.run_once() == 3  # removes seals that the other process remembers
        other.record("new")
        assert other.sealer.run_once() == 1
        assert log.verify(full=True).outcome == "ok"
        assert log.sealer.run_once() == 0 and not errors

        (key,) = _seal_objects(client)
        versions = client.objects["events", key]
        versions.append(json.dumps({**json.loads(versions[-1]), "key_id": "deadbeef"}).encode())
        log.record("refused")
        assert log.sealer.run_once() == 0
        assert "REFUSED to extend Layer-2 history" in str(errors[-1])
        versions.append(b"not json")
        assert log.sealer.run_once() == 0 and len(errors) == 2


def test_sealing_uses_tips_without_full_scan(client, monkeypatch, tmp_path):
    def unexpected_scan(self):
        raise AssertionError("sealing scanned all historical records")

    monkeypatch.setattr(S3View, "seal_records", unexpected_scan)
    errors: list[BaseException] = []
    with _log(client, anchor_path=str(tmp_path / "anchor"), on_error=errors.append) as log:
        for _ in range(8):
            log.record("event")
            assert log.sealer.run_once() == 1
        assert len(_seal_objects(client)) == 8 and not errors


def test_verification_and_retention_read_every_seal_again(client):
    with _log(client, max_age=3600.0) as log:
        for _ in range(5):
            log.record("event")
            log.sealer.run_once()
        for maintenance in (lambda: log.verify(full=True), log.retention.run_once):
            client.calls.clear()
            maintenance()
            assert client.calls["GET", "seals"] == 6


def test_settled_rows_match_a_scan_of_the_whole_stream(client, monkeypatch):
    """Sealing must cover exactly the rows verification counts, wherever it starts reading."""
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 4)
    with _log(client) as log:
        store, journal = log.storage.store, log.storage.journal
        for n in range(18):
            log.record(f"event.{n}")
        refs = list(journal.entries())
        journal.retire(refs[:6])
        with patch.object(store, "swap", side_effect=_fail_on_tombstone(store)):
            for ref in (refs[8], refs[13]):  # search fields gone, the body still counts
                with pytest.raises(RuntimeError):
                    journal.retire([ref])
        store.delete_keys([log.storage.layout.event(refs[10].entry_id)])
        for ref, body in ((refs[12], b""), (refs[15], b"not json")):  # emptied and garbled by hand
            client.put_object(
                Bucket="events", Key=log.storage.layout.event(ref.entry_id), Body=body
            )

        def full_scan(view: S3View, after: int) -> list[tuple[int, str | None]]:
            found = []
            for page in view._pages(after):
                for ref, body in log.storage.fetch_events(page):
                    row = decode_row(body, ref) if body is not None else None
                    found.append((ref.id, row["row_mac"] if row else None))
            return found

        cutoff = now_utc() + timedelta(seconds=1)
        with log.storage.connect() as view:
            assert [ident for ident, _ in full_scan(view, 0)] == [7, 8, 9, 10, 12, *range(14, 19)]
            for after in range(20):
                for limit in (1, 3, 100):
                    rows = view.settled_rows_after(after, cutoff, limit)
                    assert [(r.id, r.row_mac) for r in rows] == full_scan(view, after)[:limit]


def _fail_on_tombstone(store):
    swap = store.swap

    def fail(key, data, *, etag):
        if "/events/" in key and not data:
            raise RuntimeError("the pruning pod died")
        return swap(key, data, etag=etag)

    return fail
