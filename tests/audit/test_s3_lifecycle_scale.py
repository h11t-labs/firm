"""Measure maintenance and concurrent publication on a million-event S3 log."""

from __future__ import annotations

import os
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from threading import Barrier
from time import perf_counter
from typing import Any

import pytest

from firm.audit import AuditLog, S3Storage
from firm.audit.archive import Archive, Archiver
from firm.audit.object_store import ObjectStore, UnknownWriteOutcome
from firm.audit.storage.s3.journal import BATCH_SIZE
from tests.audit.conftest import MemoryS3
from tests.audit.test_s3_scale import STREAM, Bucket, N, _seed


class LifecycleBucket(Bucket):
    """Overlay mutable versions on the read-only, file-backed seed."""

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        key = kwargs["Key"]
        if "/events/" not in key:
            return super().get_object(**kwargs)
        with self.lock:
            materialized = (kwargs["Bucket"], key) in self.objects
        if not materialized:
            return super().get_object(**kwargs)
        result = MemoryS3.get_object(self, **kwargs)
        with self.lock:
            self.downloaded += result["Body"].getbuffer().nbytes
        return result


@contextmanager
def _measure(client: LifecycleBucket, phase: str, budget: int) -> Generator[None]:
    start = client.request_count
    client.downloaded = 0
    before = perf_counter()
    yield
    elapsed = perf_counter() - before
    requests = client.request_count - start
    print(phase, requests, "GET bytes", client.downloaded, "seconds", round(elapsed, 3), flush=True)
    assert requests <= budget


@pytest.mark.skipif(os.getenv("FIRM_AUDIT_SCALE") != "1", reason="opt-in million event fixture")
def test_million_lifecycle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    client = LifecycleBucket(tmp_path / "events.bin")
    _seed(client)

    def restart() -> AuditLog:
        return AuditLog(storage=S3Storage("events", log_id=STREAM, client=client), max_age=3600)

    expired = 2 * BATCH_SIZE
    with restart() as log:
        assert isinstance(log.storage, S3Storage)
        # Conditional overwrites require actual object versions for the expired prefix.
        for ident in range(1, expired + 1):
            key = log.storage.layout.event(f"{ident:026}")
            client.objects["events", key] = [log.storage.store.read(key)[0]]
        boundary = log.get(expired + 1)
        assert boundary
        clock = boundary["created_at"] + timedelta(hours=1)
        monkeypatch.setattr("firm.audit.retention.now_utc", lambda: clock)

    archive = Archive(ObjectStore("cold", client=client))
    with _measure(client, "archive", 900), restart() as log:
        worker = Archiver(log, archive)
        worker.enable()
        first = worker.run_once(batch_size=BATCH_SIZE)
        assert first
    with _measure(client, "guarded prune", 1500), restart() as log:
        assert log.retention.run_once() == BATCH_SIZE
        assert log.retention.last_blocked_unarchived == BATCH_SIZE
        assert log.get(1) is None and log.get(BATCH_SIZE + 1)

    with (
        _measure(client, "interrupted archive", 900),
        restart() as log,
        monkeypatch.context() as fault,
    ):
        fault.setattr(client, "fail_key", "/manifest.json")
        with pytest.raises(UnknownWriteOutcome):
            Archiver(log, archive).run_once(batch_size=BATCH_SIZE)
        assert isinstance(log.storage, S3Storage)
        pending = list(log.storage.store.iter_keys(log.storage.layout.archive_pending))
        assert len(pending) == 1

    writers = 4
    per_writer = BATCH_SIZE // writers
    gate = Barrier(writers + 1)

    def append(writer: int) -> None:
        with restart() as replica:
            gate.wait(timeout=30)
            for i in range(per_writer):
                replica.record("appended", correlation_id=f"{writer}-{i}")

    with (
        _measure(client, "resume and concurrent writes", 6000),
        ThreadPoolExecutor(writers) as pool,
    ):
        futures = [pool.submit(append, writer) for writer in range(writers)]
        with restart() as log:
            gate.wait(timeout=30)
            second = Archiver(log, archive).run_once(batch_size=BATCH_SIZE)
            assert second and second != first
            assert second.key == f"{archive.prefix}{pending[0].rsplit('/', 1)[1]}/manifest.json"
        for future in futures:
            future.result()

    with _measure(client, "prune after restart", 1100), restart() as log:
        assert log.retention.run_once() == BATCH_SIZE
        assert log.retention.run_once() == 0
    with _measure(client, "cold validation", 330), restart() as log:
        assert isinstance(log.storage, S3Storage)
        assert not list(log.storage.store.iter_keys(log.storage.layout.archive_pending))
        assert log.storage.count_events() == N + writers * per_writer - expired
        assert log.get(expired) is None and log.get(expired + 1) == boundary
        recent = log.history(limit=writers * per_writer)
        assert [row["id"] for row in recent] == list(range(N + len(recent), N, -1))
        assert {row["correlation_id"] for row in recent} == {
            f"{w}-{i}" for w in range(writers) for i in range(per_writer)
        }
        assert [e["original_id"] for r in (first, second) for e in archive.read(r)] == list(
            range(1, expired + 1)
        )
    archive.close()
