"""Grouped publication uses v1 retry coordinates and existing retention fences."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from unittest.mock import patch

import pytest

from firm._core.clock import now_utc
from firm.audit import AuditLog, S3Storage, UnknownBatchOutcome
from firm.audit.storage.s3.journal import Journal

LOG = "00000000-0000-0000-0000-000000000001"


def open_log(client, **options):
    return AuditLog(storage=S3Storage("events", log_id=LOG, client=client), **options)


def test_one_page_and_individual_retirement(object_client):
    with open_log(object_client, max_age=3600) as log:
        pair = [log.prepare("old", created_at=now_utc() - timedelta(days=1)), log.prepare("new")]
        receipts = log.write_many(pair)
        assert log.storage.batch_status()["grouped"] == 1
        assert sum(len(v) for (_, k), v in object_client.objects.items() if "/batches/" in k) == 1
        assert log.retention.run_once() == 1
    with open_log(object_client) as reader:
        assert reader.write_many(pair) == receipts
        assert reader.get(1) is None
        assert reader.get(receipts[1])["action"] == "new"
        assert len(reader.history()) == 1


def test_lost_page_response_and_replay(object_client):
    replace = Journal.replace

    def lost(*args):
        assert replace(*args)
        raise TimeoutError

    with open_log(object_client) as log:
        events = [log.prepare("create", subject=("Invoice", i)) for i in range(1, 5)]
        with patch.object(Journal, "replace", lost), pytest.raises(UnknownBatchOutcome) as err:
            log.write_many(events)
    with open_log(object_client) as reader:
        assert len(reader.write_many(err.value.events)) == 4
        assert len(reader.history()) == 4
        assert reader.history(subject=("Invoice", 3))[0]["id"] == 3


def test_overlapping_groups_across_page_boundary(object_client, monkeypatch):
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 3)
    with open_log(object_client) as a, open_log(object_client) as b, ThreadPoolExecutor(2) as pool:
        a.record("seed")
        first, shared, last = [a.prepare(name) for name in ("first", "shared", "last")]
        one = pool.submit(a.write_many, [first, shared])
        two = pool.submit(b.write_many, [shared, last])
        assert one.result()[1] == two.result()[0]
        assert sorted(row["action"] for row in a.history()) == ["first", "last", "seed", "shared"]


def test_full_page_successor_stays_grouped(object_client, monkeypatch):
    monkeypatch.setattr("firm.audit.storage.s3.journal.BATCH_SIZE", 2)
    with open_log(object_client) as log:
        log.write_many([log.prepare("a"), log.prepare("b")])
        second = [log.prepare("c"), log.prepare("d")]
        receipts = log.write_many(second)
        assert log.storage.batch_status()["grouped"] == 2
        assert log.write_many(second) == receipts
        assert [row["id"] for row in log.history()] == [4, 3, 2, 1]


def test_group_parallel_uploads_drain_before_replay(object_client, monkeypatch):
    from threading import Barrier, Event

    together = Barrier(2, timeout=5)
    completed = Event()
    upload = Journal._upload
    with open_log(object_client) as log:
        pair = [log.prepare("before"), log.prepare("after")]

        def interrupted(self, entry, body):
            together.wait()
            if entry == pair[0].entry_id:
                raise TimeoutError
            result = upload(self, entry, body)
            completed.set()
            return result

        with monkeypatch.context() as patcher:
            patcher.setattr(Journal, "_upload", interrupted)
            with pytest.raises(UnknownBatchOutcome):
                log.write_many(pair)
            assert completed.is_set()
            assert log.count() == 0
        log.write_many(pair)
        assert [row["action"] for row in log.history()] == ["after", "before"]


def test_local_writers_commit_once_per_batch_under_contention(object_client, monkeypatch):
    from threading import Barrier
    from time import sleep

    gate = Barrier(64, timeout=30)
    attempts = []
    replace = Journal.replace

    def delayed_replace(self, number, page, tag):
        attempts.append(number)
        sleep(0.001)
        return replace(self, number, page, tag)

    monkeypatch.setattr(Journal, "replace", delayed_replace)
    with open_log(object_client) as log:

        def publish(i):
            gate.wait()
            if i % 2:
                log.record(str(i))
            else:
                log.write_many([log.prepare(str(i)), log.prepare(f"extra-{i}")])

        with ThreadPoolExecutor(64) as pool:
            list(pool.map(publish, range(64)))
        assert len(attempts) == 64
        assert log.count() == 96
        assert {r["action"] for r in log.history(limit=100)} == (
            {str(i) for i in range(64)} | {f"extra-{i}" for i in range(0, 64, 2)}
        )
