"""Offline recovery check for a small, quiescent, versioned S3 prefix."""

from __future__ import annotations

import time
from contextlib import closing
from typing import Any

from botocore.exceptions import ClientError

Snapshot = dict[str, list[str]]


def snapshot(client: Any, bucket: str, prefix: str) -> Snapshot:
    """Capture current versions and delete markers. Never request a pinned version."""
    versions = _latest(client, bucket, prefix)
    if not versions:
        raise ValueError("empty recovery snapshot")
    return versions


def _latest(client: Any, bucket: str, prefix: str) -> Snapshot:
    versions: Snapshot = {}
    pages = client.get_paginator("list_object_versions").paginate(Bucket=bucket, Prefix=prefix)
    for page in pages:
        for field in ("Versions", "DeleteMarkers"):
            for item in page.get(field, []):
                if not item["IsLatest"]:
                    continue
                key = item["Key"]
                version = item["VersionId"]
                if key in versions or not version or version == "null":
                    raise ValueError("expected unique current versions in a versioned prefix")
                versions[key] = [version, field]
    return versions


def differences(client: Any, bucket: str, prefix: str, expected: Snapshot) -> set[str]:
    """Independently verify LIST and unpinned GET, including deleted keys."""
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    listed = {item["Key"] for page in pages for item in page.get("Contents", [])}
    live = {k for k, (_, field) in expected.items() if field == "Versions"}
    stale = listed ^ live
    for key, (version, field) in expected.items():
        try:
            result = client.get_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("NoSuchKey", "404"):
                raise
            if field != "DeleteMarkers":
                stale.add(key)
            continue
        with closing(result["Body"]) as body:
            while body.read(65536):
                pass
        if field != "Versions" or result.get("VersionId") != version:
            stale.add(key)
    return stale


def wait_ready(
    client: Any, bucket: str, prefix: str, expected: Snapshot, *, timeout: float = 60
) -> float:
    """Fail closed unless two consecutive passes match the frozen source."""
    if not expected or any(not key.startswith(prefix) for key in expected):
        raise ValueError("invalid recovery scope")
    start = time.monotonic()
    clean = 0
    while True:
        stale = differences(client, bucket, prefix, expected)
        # A missing key and an unreplicated delete marker both produce a 404.
        current = _latest(client, bucket, prefix)
        stale.update(
            k for k in current.keys() | expected.keys() if current.get(k) != expected.get(k)
        )
        elapsed = time.monotonic() - start
        if elapsed >= timeout:
            raise TimeoutError(f"rejoin failed after {elapsed:.2f}s with {len(stale)} stale keys")
        if stale:
            print(f"quarantined after {elapsed:.2f}s, {len(stale)} stale keys")
            clean = 0
        else:
            clean += 1
            if clean == 2:
                return elapsed
        time.sleep(0.5)


def main() -> None:
    """Compare two direct endpoints while writes to the prefix are suspended."""
    import argparse

    import boto3

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bucket")
    parser.add_argument("prefix")
    parser.add_argument("--source", required=True)
    parser.add_argument("--candidate", required=True)
    args = parser.parse_args()
    if not args.prefix.endswith("/") or args.source.rstrip("/") == args.candidate.rstrip("/"):
        parser.error("provide a prefix ending in / and two distinct direct endpoints")
    with (
        closing(boto3.client("s3", endpoint_url=args.source)) as source,
        closing(boto3.client("s3", endpoint_url=args.candidate)) as candidate,
    ):
        expected = snapshot(source, args.bucket, args.prefix)
        if differences(source, args.bucket, args.prefix, expected):
            raise RuntimeError("source inconsistent")
        elapsed = wait_ready(candidate, args.bucket, args.prefix, expected)
        if snapshot(source, args.bucket, args.prefix) != expected:
            raise RuntimeError("source changed during recovery")
        print(f"Matched {len(expected)} keys in {elapsed:.2f}s")


if __name__ == "__main__":
    main()
