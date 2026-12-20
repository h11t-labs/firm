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
