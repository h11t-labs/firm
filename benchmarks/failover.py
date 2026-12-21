"""Cross-node reads before and after the fourth disposable MinIO process rejoins."""

import os
import sys
import time
from contextlib import closing

import boto3

from firm.audit import AuditLog, S3Storage
from firm.cache import S3Cache
from firm.channel import S3Channel
from firm.queue import S3Queue, job

from .workloads import require


def _wait_for_rejoin(endpoint: str, bucket: str) -> None:
    """Check a separate overwritten object before routing Firm traffic to this node."""
    start = time.monotonic()
    with closing(boto3.client("s3", endpoint_url=endpoint)) as client:
        for attempt in range(60):
            with closing(client.get_object(Bucket=bucket, Key="rejoin-probe")["Body"]) as body:
                observed = body.read()
            if observed == b"degraded":
                print(f"Rejoin probe visible after {time.monotonic() - start:.3f}s")
                return
            require(observed == b"seed", f"unexpected probe value {observed!r}")
            if not attempt:
                print("::warning::MinIO reported cluster health before seeing the new probe")
            time.sleep(0.5)
    raise AssertionError("MinIO served a stale probe throughout rejoin")


def main(phase: str) -> None:
    node = {"seed": 3, "degraded": 1, "rejoined": 3}[phase]
    endpoint = f"http://127.0.0.1:{19000 + node}"
    bucket = "firm-failover"
    if os.getenv("GITHUB_ACTIONS") != "true":
        raise RuntimeError("only run on a disposable benchmark runner")
    if phase == "seed":
        with closing(boto3.client("s3", endpoint_url=endpoint)) as client:
            client.create_bucket(Bucket=bucket)
            client.put_bucket_versioning(
                Bucket=bucket, VersioningConfiguration={"Status": "Enabled"}
            )
    if phase == "rejoined":
        _wait_for_rejoin(endpoint, bucket)
    seen: list[str] = []

    @job()
    def process(value: str) -> None:
        seen.append(value)

    with (
        S3Cache(bucket, endpoint_url=endpoint) as cache,
        S3Channel(bucket, endpoint_url=endpoint) as channel,
        S3Queue(bucket, endpoint_url=endpoint) as queue,
        AuditLog(
            storage=S3Storage(
                bucket, log_id="00000000-0000-0000-0000-000000000001", endpoint_url=endpoint
            )
        ) as log,
    ):
        if phase != "seed":
            expected = ["seed"] if phase == "degraded" else ["seed", "degraded"]
            count = cache.get("n")
            require(count == len(expected), f"{phase} counter {count!r}, expected {len(expected)}")
            require(channel.summary()["messages"] == len(expected), "message count mismatch")
            require(
                [row["action"] for row in log.search(sort="id", dir="asc")] == expected,
                "audit mismatch",
            )
            require(queue.drain() == 1 and seen == [expected[-1]], "job mismatch")
        if phase != "rejoined":
            cache.increment("n")
            channel.broadcast("topic", phase)
            queue.enqueue(process, phase)
            log.record(phase)
            require(cache.get("n") == (1 if phase == "seed" else 2), "writer counter mismatch")
            with closing(boto3.client("s3", endpoint_url=endpoint)) as client:
                client.put_object(Bucket=bucket, Key="rejoin-probe", Body=phase.encode())
    print(f"Verified MinIO {phase} at {endpoint}")


if __name__ == "__main__":
    main(sys.argv[1])
