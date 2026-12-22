"""Cross-node reads before and after the fourth disposable MinIO process rejoins."""

import json
import os
import sys
from contextlib import closing
from pathlib import Path

import boto3

from firm._core.s3.rejoin import differences, snapshot, wait_ready
from firm.audit import AuditLog, S3Storage
from firm.cache import S3Cache
from firm.channel import S3Channel
from firm.queue import S3Queue, job

from .workloads import require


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
    checkpoint = Path(os.environ["FIRM_REJOIN_CHECKPOINT"])
    if phase == "rejoined":
        with closing(boto3.client("s3", endpoint_url=endpoint)) as client:
            expected_versions = json.loads(checkpoint.read_text())
            elapsed = wait_ready(client, bucket, "", expected_versions)
            print(f"Rejoined after {elapsed:.2f}s across {len(expected_versions)} keys")
    seen: list[str] = []
    errors: list[BaseException] = []

    @job()
    def process(value: str) -> None:
        seen.append(value)

    with (
        S3Cache(bucket, endpoint_url=endpoint) as cache,
        S3Channel(bucket, endpoint_url=endpoint) as channel,
        S3Queue(bucket, endpoint_url=endpoint, on_error=errors.append) as queue,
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
            require(not errors, f"worker errors after drain {errors!r}")
            require(queue.sweep_arguments() == 0, "orphan arguments after drain")
        if phase != "rejoined":
            cache.increment("n")
            channel.broadcast("topic", phase)
            queue.enqueue(process, phase)
            log.record(phase)
            require(cache.get("n") == (1 if phase == "seed" else 2), "writer counter mismatch")
    if phase == "degraded":
        with closing(boto3.client("s3", endpoint_url=endpoint)) as client:
            versions = snapshot(client, bucket, "")
            require(not differences(client, bucket, "", versions), "survivor inconsistent")
            checkpoint.write_text(json.dumps(versions))
    print(f"Verified MinIO {phase} at {endpoint}")


if __name__ == "__main__":
    main(sys.argv[1])
