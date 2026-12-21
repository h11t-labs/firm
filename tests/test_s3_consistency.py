"""The object-store contract required by all S3 modules."""

import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from firm._core.s3.objects import ObjectStore
from tests.audit.conftest import MemoryS3


def check_cluster(stores):
    key = stores[0].prefix + "slot"
    tag = None
    for generation in range(3):
        barrier = Barrier(len(stores), timeout=15)

        def contend(i, generation=generation, tag=tag, barrier=barrier):
            value = f"{generation}-{i}".encode()
            barrier.wait()
            return value if stores[i].swap(key, value, etag=tag) else None

        with ThreadPoolExecutor(len(stores)) as pool:
            (winner,) = [v for v in pool.map(contend, range(len(stores))) if v is not None]
        current = stores[0].read_tagged(key)
        assert current and current[0] == winner
        for reader in stores:
            assert reader.exists(key)
            assert reader.read_tagged(key) == current
            assert list(reader.iter_keys(reader.prefix)) == [key]
            assert not reader.swap(key, b"stale", etag=tag)
        tag = current[1]
    stores[0].delete_if_match(key, tag)
    for reader in stores:
        assert reader.read_tagged(key) is None
        assert list(reader.iter_keys(reader.prefix)) == []


def test_memory_consistency():
    client = MemoryS3()
    check_cluster([ObjectStore("test", prefix="race", client=client) for _ in range(4)])


@pytest.mark.backend_contract
def test_live_s3_consistency(live_s3):
    primary, bucket, prefix = live_s3
    endpoints = [primary.meta.endpoint_url, *os.getenv("FIRM_TEST_S3_PEERS", "").split()]
    stores = []
    try:
        for i in range(max(4, len(endpoints))):
            stores.append(
                ObjectStore(
                    bucket,
                    prefix=prefix,
                    region=primary.meta.region_name,
                    endpoint_url=endpoints[i % len(endpoints)],
                    total_attempts=1,
                )
            )
        check_cluster(stores)
    finally:
        for store in stores:
            store.close()
