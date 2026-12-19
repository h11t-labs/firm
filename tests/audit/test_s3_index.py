"""Cold S3 reads, search projections and repair across independent pods."""

import json
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import Mock
from uuid import uuid4

import pytest

from firm.audit import AuditLog, S3Storage
from firm.audit.object_store import ObjectConflict
from firm.audit.storage.s3 import catalog, queries
from firm.audit.storage.s3.catalog import directory


def test_cold_search_is_read_only_and_bounded(s3_log, object_client, monkeypatch):
    for i in range(1000):
        s3_log.record("changed", references=[("Dossier", str(i % 100))])
    s3_log.record("other", subject=("Document", 7))

    def deny(**kwargs):
        pytest.fail("reader attempted a write")

    monkeypatch.setattr(object_client, "put_object", deny)
    monkeypatch.setattr(object_client, "delete_objects", deny)
    with AuditLog(
        storage=S3Storage("events", stream=s3_log.storage.stream, client=object_client)
    ) as pod:
        start = object_client.request_count
        assert len(pod.history(related_to=("Dossier", "42"))) == 10
        assert object_client.request_count - start <= 15
        start = object_client.request_count
        assert pod.get(44)["id"] == 44
        assert object_client.request_count - start == 2
        start = object_client.request_count
        assert len(pod.history(limit=25)) == 25
        assert object_client.request_count - start <= 27
        start = object_client.request_count
        assert queries.audit_count(pod, subject=("Document", 7)) == 1
        assert object_client.request_count - start <= 4
        assert queries.audit_search(pod, subject=("Document", 7))[0]["id"] == 1001


def test_cold_history_after_every_append(s3_log, object_client):
    for i in range(50):
        s3_log.record(str(i))
        assert s3_log.history(limit=1)[0]["id"] == i + 1
    assert s3_log.get(50)["action"] == "49"
    start = object_client.request_count
    assert len(s3_log.history(limit=5)) == 5
    assert object_client.request_count - start == 7
    storage = s3_log.storage
    key = next(storage.store.iter_keys(storage.layout.batches))
    object_client.objects["events", key].append(b"[]")
    with pytest.raises(ObjectConflict, match="batch size"):
        s3_log.history()


def test_index_ignores_changed_and_missing_events(s3_log, object_client):
    first = s3_log.record("old", subject=("Document", 7))
    second = s3_log.record("other")
    storage = s3_log.storage
    assert storage.refresh_index() == 0
    assert s3_log.history(action="old")
    versions = object_client.objects["events", first.key]
    versions.append(json.dumps({**json.loads(versions[-1]), "action": "new"}).encode())
    storage.store.delete_keys([second.key])
    assert not s3_log.history(action="old", subject=("Document", 7))
    assert not s3_log.history(action="old")
    assert not s3_log.history(action="other")
    assert len(s3_log.history(action="new")) == 1


def test_repair_and_prune(s3_log, object_client):
    storage = s3_log.storage
    s3_log.record("match", data={"sensitive": "never-index-this"})
    key = storage.journal._page(0)
    versions = object_client.objects["events", key]
    assert b"never-index-this" not in versions[-1]
    page = json.loads(versions[-1])
    page[0][4] = []  # remove the search projection
    versions.append(json.dumps(page).encode())
    assert len(s3_log.history(action="match")) == 1
    assert storage.refresh_index() == 1
    s3_log.max_age = -1
    assert s3_log.retention.run_once() == 1
    assert b"match" not in versions[-1]
    assert not s3_log.history(action="match")


def test_interrupted_refresh_keeps_tail_searchable(s3_log, object_client, monkeypatch):
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 2)
    for i in range(5):
        s3_log.record("changed", data={"n": i})
    storage = s3_log.storage
    for key in storage.store.iter_keys(storage.layout.batches):
        versions = object_client.objects["events", key]
        page = json.loads(versions[-1])
        page[0][4] = []  # remove the search projection
        versions.append(json.dumps(page).encode())
    original = storage.store.swap

    def interrupt(key, body, *, etag):
        if key == storage.journal._page(1):
            raise TimeoutError
        return original(key, body, etag=etag)

    with monkeypatch.context() as patch:
        patch.setattr(storage.store, "swap", interrupt)
        with pytest.raises(TimeoutError):
            storage.refresh_index()
    assert len(s3_log.history(action="changed")) == 5
    assert storage.refresh_index() == 2
    assert storage.refresh_index() == 0


def test_missing_intermediate_manifest_fails_closed(s3_log, monkeypatch):
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 2)
    for i in range(5):
        s3_log.record(str(i))
    storage = s3_log.storage
    storage.store.delete_keys([storage.journal._page(1)])
    with pytest.raises(ObjectConflict, match="discontinuous"):
        s3_log.history()


def test_no_expired_payload_reads(s3_log, monkeypatch):
    for i in range(20):
        s3_log.record(str(i))
    storage = s3_log.storage
    read = storage.store.read

    def check(key, **kwargs):
        assert not key.startswith(storage.layout.events)
        return read(key, **kwargs)

    monkeypatch.setattr(storage.store, "read", check)
    s3_log.max_age = 3600
    assert s3_log.retention.run_once() == 0


def _covered(log: AuditLog) -> set[int]:
    journal = log.storage.journal
    tags = {
        journal._number(key): tag for key, tag in journal.store.iter_objects(journal.layout.batches)
    }
    return set(directory(journal, tags))


def test_a_full_page_is_indexed_once(s3_log, object_client, monkeypatch):
    """Many writers meet a page that just filled up. They must not repeat its index work."""
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 8)
    postings: list[str] = []
    put = object_client.put_object

    def count(**kwargs):
        if "~" in kwargs["Key"]:
            postings.append(kwargs["Key"])
        return put(**kwargs)

    monkeypatch.setattr(object_client, "put_object", count)
    for i in range(8):
        s3_log.record("event", correlation_id=str(i))
    assert len(postings) == 8 and _covered(s3_log) == {0}

    barrier = Barrier(6)
    stream = s3_log.storage.stream

    def write(_):
        with AuditLog(storage=S3Storage("events", stream=stream, client=object_client)) as pod:
            barrier.wait()
            pod.record("next")

    with ThreadPoolExecutor(6) as pool:
        list(pool.map(write, range(6)))
    assert len(postings) == 8
    assert queries.audit_count(s3_log) == 14


def test_a_failed_page_index_neither_loses_nor_hides_events(object_client, monkeypatch):
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 4)
    errors: list[BaseException] = []
    storage = S3Storage("events", stream=str(uuid4()), client=object_client)
    with AuditLog(storage=storage, on_error=errors.append) as log:
        with monkeypatch.context() as patch:
            patch.setattr(catalog, "close_page", Mock(side_effect=ObjectConflict("contention")))
            for i in range(6):
                log.record("event", subject=("Document", i))
        assert [str(error) for error in errors] == ["contention"]
        assert _covered(log) == set()
        assert queries.audit_count(log) == 6  # read from the page itself
        assert log.history(subject=("Document", 2))[0]["id"] == 3
        for _ in range(2):
            log.record("event")
        assert _covered(log) == {0, 1}  # the next full page also repairs its predecessor
        assert len(errors) == 1
