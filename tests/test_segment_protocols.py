"""Protocol experiments use the same prepared bytes across independent S3 clients."""

import itertools
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest

from benchmarks.backend import open_backend
from benchmarks.segments import Prototype
from firm._core.s3.objects import ObjectConflict, ObjectStore
from firm.audit import PreparedEvent


@pytest.mark.parametrize("protocol", ["slots", "manifest"])
def test_overlapping_replay_after_lost_commit(protocol):
    with open_backend("memory") as b:

        def pod():
            return Prototype(ObjectStore(**b.options), protocol)

        first, second, third = [b.log.prepare(k) for k in ("first", "second", "third")]
        p = pod()
        swap = p.store.swap

        def lost(*args, **kwargs):
            assert swap(*args, **kwargs)
            raise TimeoutError

        with patch.object(p.store, "swap", lost), pytest.raises(TimeoutError):
            p.publish([first, second])
        assert pod().publish([second, third]) == [2, 3]
        assert pod().publish([first, second]) == [1, 2]
        with pytest.raises(ObjectConflict):
            pod().publish([PreparedEvent(first.body.replace("first", "other"))])


@pytest.mark.parametrize("protocol", ["slots", "manifest"])
def test_competing_segment_writers(protocol):
    with open_backend("memory") as b, ThreadPoolExecutor(8) as pool:
        events = [b.log.prepare(str(i)) for i in range(17)]

        def publish(i):
            return Prototype(ObjectStore(**b.options), protocol).publish(events[i : i + 2])

        result = list(pool.map(publish, range(16)))
        assert all(left[1] == right[0] for left, right in itertools.pairwise(result))
        reader = Prototype(ObjectStore(**b.options), protocol)
        reader.refresh()
        assert {index for index, _ in reader.entries.values()} == set(range(1, 18))


def test_packed_concurrent_replay_and_partial_retirement():
    from benchmarks.packed import Packed

    with open_backend("memory") as b, ThreadPoolExecutor(8) as pool:

        def pod():
            return Packed(ObjectStore(**b.options))

        events = [b.log.prepare(str(i)) for i in range(17)]
        result = list(pool.map(lambda i: pod().publish(events[i : i + 2]), range(16)))
        assert all(left[1] == right[0] for left, right in itertools.pairwise(result))
        ids = pod().publish(events)
        assert sorted(ids) == list(range(1, 18))
        assert list(pod().history("4")) == [(ids[4], events[4])]
        assert pod().get(ids[4]) == events[4]
        with pytest.raises(ObjectConflict):
            pod().retire(ids[4], events[3], lambda: None)
        assert pod().retire(ids[4], events[4], lambda: None)
        assert pod().publish(events) == ids
        assert pod().get(ids[4]) is None
        assert dict(pod().history()) == {
            i: e for i, e in zip(ids, events, strict=True) if i != ids[4]
        }


def test_packed_lost_response_and_changed_policy():
    from benchmarks.packed import Packed

    with open_backend("memory") as b:
        writer = Packed(ObjectStore(**b.options))
        events = [b.log.prepare(str(i)) for i in range(3)]
        swap = writer.store.swap

        def lost(*args, **kwargs):
            assert swap(*args, **kwargs)
            raise TimeoutError

        with patch.object(writer.store, "swap", lost), pytest.raises(TimeoutError):
            writer.publish(events)
        reader = Packed(ObjectStore(**b.options))
        assert reader.publish(events) == [1, 2, 3]

        def recheck():
            if not reader.retire(2, events[1], lambda: None):
                raise RuntimeError("guard changed")

        with pytest.raises(RuntimeError, match="guard changed"):
            writer.retire(1, events[0], recheck)
        assert list(reader.history()) == [(3, events[2]), (1, events[0])]


@pytest.mark.backend_contract
def test_live_s3_packed_reopen(live_s3):
    from benchmarks.packed import Packed

    client, bucket, prefix = live_s3
    with open_backend("memory") as b:
        events = [b.log.prepare("write", correlation_id=str(i)) for i in range(12)]

    def pod():
        return Packed(ObjectStore(bucket, prefix=prefix, client=client))

    with ThreadPoolExecutor(4) as pool:
        ids = list(pool.map(lambda i: pod().publish(events[i : i + 4]), [0, 3, 6, 8]))
    assert ids[0][-1] == ids[1][0]
    assert ids[1][-1] == ids[2][0]
    assert ids[2][-2:] == ids[3][:2]
    assigned = pod().publish(events)
    assert sorted(assigned) == list(range(1, 13))
    assert pod().retire(assigned[2], events[2], lambda: None)
    assert pod().publish(events) == assigned
    assert dict(pod().history()) == {
        i: e for i, e in zip(assigned, events, strict=True) if i != assigned[2]
    }
