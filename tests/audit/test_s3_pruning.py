"""An authorized S3 prune always finishes, whatever happened to the stored event bytes."""

from __future__ import annotations

import json
from datetime import timedelta
from unittest.mock import patch

import pytest

from firm._core.clock import now_utc
from firm.audit import AuditLog, S3Storage
from firm.audit.object_store import ObjectConflict

KEY = "s3-pruning-row-and-seal-secret-0123456789"
STREAM = "00000000-0000-0000-0000-000000000001"


def _log(client, **kwargs) -> AuditLog:
    return AuditLog(storage=S3Storage("events", stream=STREAM, client=client), **kwargs)


def _record_old(log: AuditLog, count: int) -> list[str]:
    """Record ``count`` expired events and return their object keys."""
    receipts = [
        log.write(log.prepare(f"old.{n}", created_at=now_utc() - timedelta(hours=2)))
        for n in range(count)
    ]
    return [receipt.key for receipt in receipts]


def _seal_old(log: AuditLog) -> int:
    with patch("firm.audit.sealing.now_utc", lambda: now_utc() - timedelta(hours=1)):
        return log.sealer.run_once()


def _rewrite(client, key: str, **changes) -> None:
    """Replace an event's bytes in place. Without ``changes`` only the JSON layout differs."""
    versions = client.objects["events", key]
    versions.append(json.dumps({**json.loads(versions[-1]), **changes}, indent=2).encode())


def _live_bodies(client) -> list[str]:
    return [
        key
        for (_, key), versions in client.objects.items()
        if f"{STREAM}/events/" in key and versions[-1]
    ]


def test_an_edited_event_does_not_block_unsigned_retention(object_client):
    with _log(object_client, max_age=3600.0) as log:
        keys = _record_old(log, 6)
        log.record("new")
        _rewrite(object_client, keys[2], data='{"redacted":true}')
        assert log.retention.run_once() == 6
        assert len(_live_bodies(object_client)) == 1
        assert [row["action"] for row in log.history()] == ["new"]
        assert log.retention.run_once() == 0


def test_a_reserialized_event_is_pruned_with_its_verified_range(object_client):
    """The row MAC covers the stored values, not the object's bytes: verify calls this range ok,
    so retention has to be able to retire it too."""
    with _log(object_client, mac_key=KEY, grace=0.0, max_age=3600.0) as log:
        keys = _record_old(log, 5)
        assert _seal_old(log) == 5
        _rewrite(object_client, keys[1])
        assert log.verify(full=True).outcome == "ok"
        assert log.retention.run_once() == 5
        assert not _live_bodies(object_client)
        assert not log.storage.store.exists(log.storage.layout.prune)
        assert log.verify(full=True).outcome == "ok"


def test_an_edited_event_below_the_activation_boundary_is_pruned(object_client):
    """Rows from before activation carry no MAC. SQL retires them with the range above."""
    with _log(object_client) as unsigned:
        keys = _record_old(unsigned, 3)
    with _log(object_client, mac_key=KEY, grace=0.0, max_age=3600.0) as log:
        assert _seal_old(log) == 0  # activation only
        _record_old(log, 2)
        assert _seal_old(log) == 2
        _rewrite(object_client, keys[0], data='{"redacted":true}')
        assert log.retention.run_once() == 5
        assert not _live_bodies(object_client)
        assert log.verify(full=True).tampered_count == 0


def test_maintenance_finishes_a_crashed_prune_over_changed_bytes(object_client):
    """Once the floor is on record, completing the prune gates every maintenance scope."""
    with _log(object_client, mac_key=KEY, grace=0.0, max_age=3600.0) as log:
        keys = _record_old(log, 5)
        assert _seal_old(log) == 5
        store = log.storage.store
        swap = store.swap

        def die(key, data, *, etag):
            if key in keys and not data:
                raise RuntimeError("the pruning pod died")
            return swap(key, data, etag=etag)

        with patch.object(store, "swap", die), pytest.raises(RuntimeError, match="pod died"):
            log.retention.run_once()
        assert store.exists(log.storage.layout.prune) and len(_live_bodies(object_client)) == 5
        _rewrite(object_client, keys[0])
        _rewrite(object_client, keys[3], action="changed")

        assert log.verify(full=True).outcome == "ok"
        assert not store.exists(log.storage.layout.prune)
        assert not _live_bodies(object_client)
        assert log.storage.refresh_index() == 0
        log.record("next")
        assert log.sealer.run_once() == 1
        assert [row["id"] for row in log.history()] == [6]


def test_changed_signed_values_still_refuse_the_prune_before_any_deletion(object_client):
    errors: list[BaseException] = []
    with _log(object_client, mac_key=KEY, grace=0.0, max_age=3600.0, on_error=errors.append) as log:
        keys = _record_old(log, 3)
        assert _seal_old(log) == 3
        _rewrite(object_client, keys[1], action="forged")
        assert log.retention.run_once() == 0
        assert log.retention.last_refused_tampered == 1
        assert "REFUSED to prune" in str(errors[0])
        assert not log.storage.store.exists(log.storage.layout.prune)
        assert len(_live_bodies(object_client)) == 3
        assert log.verify(full=True).outcome == "tampered"


def test_an_event_that_keeps_changing_is_named(object_client):
    with _log(object_client, max_age=3600.0) as log:
        keys = _record_old(log, 2)
        store = log.storage.store
        swap = store.swap

        def race(key, data, *, etag):
            if key == keys[1] and not data:
                _rewrite(object_client, key, data=json.dumps({"write": store.client.request_count}))
            return swap(key, data, etag=etag)

        entry = log.storage.layout.parse_event(keys[1])
        with (
            patch.object(store, "swap", race),
            pytest.raises(ObjectConflict, match=rf"event 2 \({entry}\)"),
        ):
            log.retention.run_once()
        assert log.retention.run_once() == 1  # the writer stopped: the next run finishes
        assert not _live_bodies(object_client)
