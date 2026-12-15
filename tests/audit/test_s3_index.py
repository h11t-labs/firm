"""S3 search pages must be disposable, incremental, and useful to a cold pod."""

import json

import pytest

from firm.audit import AuditLog, S3Storage
from firm.audit.object_store import ObjectConflict
from firm.audit.storage.s3 import indexes, queries


def test_cold_search_and_tail_with_tiny_cache(s3_log, object_client, monkeypatch):
    monkeypatch.setattr(indexes, "_CACHE_LIMIT", 4)
    for i in range(1000):
        s3_log.record("changed", references=[("Dossier", str(i % 100))])
    assert s3_log.storage.refresh_index() == 2
    assert s3_log.storage.refresh_index() == 0
    with AuditLog(
        storage=S3Storage("events", stream=s3_log.storage.stream, client=object_client)
    ) as pod:
        for _ in range(2):
            start = object_client.request_count
            rows = pod.history(related_to=("Dossier", "42"))
            assert len(rows) == 10
            # 3 listings, 1 manifest, 2 projections and 10 matching event GETs.
            assert object_client.request_count - start <= 16
        s3_log.record("new", subject=("Dossier", 42))
        assert pod.history(related_to=("Dossier", "42"))[0]["action"] == "new"
        assert s3_log.storage.refresh_index() == 1
        assert queries.audit_count(pod, related_to=("Dossier", "42")) == 11


def test_manifest_cache_revalidates_listing(s3_log, object_client):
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
    first = s3_log.record("old")
    second = s3_log.record("other")
    storage = s3_log.storage
    assert storage.refresh_index() == 1
    assert s3_log.history(action="old")
    versions = object_client.objects["events", first.key]
    versions.append(json.dumps({**json.loads(versions[-1]), "action": "new"}).encode())
    storage.store.delete_keys([second.key])
    assert not s3_log.history(action="old")
    assert not s3_log.history(action="other")
    assert len(s3_log.history(action="new")) == 1
    storage.index.clear()
    assert len(s3_log.history(action="new")) == 1


def test_corrupt_page_rebuild_and_prune(s3_log, object_client):
    storage = s3_log.storage
    s3_log.record("match", data={"sensitive": "never-index-this"})
    assert storage.refresh_index() == 1
    key = storage.layout.search_page(0)
    versions = object_client.objects["events", key]
    assert b"never-index-this" not in versions[-1]
    versions.append(b"invalid")
    assert len(s3_log.history(action="match")) == 1
    assert storage.refresh_index() == 1
    s3_log.max_age = -1
    assert s3_log.retention.run_once() == 1
    assert not storage.store.exists(key)
    assert not s3_log.history(action="match")


def test_interrupted_refresh_keeps_tail_searchable(s3_log, monkeypatch):
    monkeypatch.setattr(indexes, "_PAGE_SIZE", 2)
    for i in range(5):
        s3_log.record("changed", data={"n": i})
    storage = s3_log.storage
    original = storage.store.swap

    def interrupt(key, body, *, etag):
        if key == storage.layout.search_page(1):
            raise TimeoutError
        return original(key, body, etag=etag)

    with monkeypatch.context() as patch:
        patch.setattr(storage.store, "swap", interrupt)
        with pytest.raises(TimeoutError):
            storage.refresh_index()
    assert len(s3_log.history(action="changed")) == 5
    assert storage.refresh_index() == 2
    assert storage.refresh_index() == 0
