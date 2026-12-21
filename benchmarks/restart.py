"""Restart the disposable RustFS benchmark container while adapters stay open."""

from __future__ import annotations

import os
import subprocess
import time
from threading import Event
from uuid import uuid4

from firm.audit import AuditLog, S3Storage
from firm.cache import S3Cache
from firm.channel import S3Channel
from firm.queue import S3Queue, job


def main() -> None:
    if (
        os.getenv("GITHUB_ACTIONS") != "true"
        or os.getenv("FIRM_BENCH_ENDPOINT") != "http://127.0.0.1:9000"
    ):
        raise RuntimeError("only run on the disposable benchmark runner")
    bucket = os.environ["FIRM_BENCH_BUCKET"]
    prefix = f"restart/{uuid4()}"
    endpoint = os.environ["FIRM_BENCH_ENDPOINT"]
    errors = Event()
    received = Event()
    messages: list[bytes] = []

    def listen(data: bytes) -> None:
        messages.append(data)
        if data == b"after":
            received.set()

    with (
        S3Cache(bucket, prefix=prefix, endpoint_url=endpoint) as cache,
        S3Queue(bucket, prefix=prefix, endpoint_url=endpoint) as queue,
        S3Channel(
            bucket,
            prefix=prefix,
            endpoint_url=endpoint,
            polling_interval=0.1,
            on_error=lambda exc: errors.set(),
        ) as channel,
        AuditLog(
            storage=S3Storage(bucket, prefix=prefix, endpoint_url=endpoint, log_id=str(uuid4()))
        ) as log,
    ):
        channel.subscribe("topic", listen)
        channel.broadcast("topic", b"before")
        cache.set("count", 1)
        queue.enqueue(job()(lambda: None))
        log.record("before")
        subprocess.run(["docker", "stop", "bench"], check=True, timeout=60)  # noqa: S607
        try:
            assert errors.wait(15), "listener did not report outage"
            try:
                cache.increment("count")
            except Exception:
                print("Counter rejected while RustFS was offline")
            else:
                raise AssertionError("counter acknowledged while offline")
        finally:
            subprocess.run(["docker", "start", "bench"], check=True, timeout=60)  # noqa: S607
        deadline = time.monotonic() + 60
        while True:
            try:
                cache.store.client.head_bucket(Bucket=bucket)
                break
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(1)
        assert cache.increment("count") == 2
        assert queue.drain() == 1
        log.record("after")
        assert [row["action"] for row in log.search(sort="id", dir="asc")] == ["before", "after"]
        channel.broadcast("topic", b"after")
        assert received.wait(15) and messages == [b"before", b"after"]
        print("RustFS restart verified across audit, queue, cache and channels")


if __name__ == "__main__":
    main()
