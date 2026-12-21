"""Shared black-box backend matrix and isolated live S3 namespace."""

from __future__ import annotations

import os
from uuid import uuid4

import pytest


@pytest.fixture
def live_s3():
    bucket = os.getenv("FIRM_TEST_S3_BUCKET")
    # CI's live job sets this so a misconfiguration fails the run instead of skipping it green.
    required = bool(os.getenv("FIRM_TEST_S3_REQUIRED"))
    if not bucket:
        message = "set FIRM_TEST_S3_BUCKET and SDK credentials for real provider tests"
        if required:
            pytest.fail(message)
        pytest.skip(message)
    if required:
        import boto3
    else:
        boto3 = pytest.importorskip("boto3")
    client = boto3.client(
        "s3",
        endpoint_url=os.getenv("FIRM_TEST_S3_ENDPOINT"),
        region_name=os.getenv("AWS_REGION", "us-east-1"),
    )
    prefix = "firm-integration/" + str(uuid4())
    try:
        yield client, bucket, prefix
    finally:
        # Delete only this fixture's objects/versions, never the supplied bucket.
        for page in client.get_paginator("list_object_versions").paginate(
            Bucket=bucket, Prefix=prefix
        ):
            objects = [
                {"Key": obj["Key"], "VersionId": obj["VersionId"]}
                for obj in page.get("Versions", []) + page.get("DeleteMarkers", [])
            ]
            if objects:
                client.delete_objects(Bucket=bucket, Delete={"Objects": objects})
        client.close()


def _targets():
    yield "sqlite"
    yield "memory_s3"
    for name, var in (("postgres", "FIRM_TEST_PG_URL"), ("mysql", "FIRM_TEST_MYSQL_URL")):
        if os.getenv(var):
            yield name
    if os.getenv("FIRM_TEST_S3_BUCKET") or os.getenv("FIRM_TEST_S3_REQUIRED"):
        yield "live_s3"


@pytest.fixture(
    params=[pytest.param(target, marks=pytest.mark.backend_contract) for target in _targets()]
)
def contract_backend(request, tmp_path):
    """Select exactly one storage backend. No database or credentials for MemoryS3."""
    name = request.param
    if name == "memory_s3":
        from tests.audit.conftest import MemoryS3

        return {"bucket": "contracts", "client": MemoryS3()}
    if name == "live_s3":
        client, bucket, prefix = request.getfixturevalue("live_s3")
        return {"bucket": bucket, "client": client, "prefix": prefix}
    if name == "sqlite":
        return {"database_url": f"sqlite:///{tmp_path}/contract.db"}
    from firm._core.database import create_engine_for

    url = os.environ[{"postgres": "FIRM_TEST_PG_URL", "mysql": "FIRM_TEST_MYSQL_URL"}[name]]
    # Match the SQL suite's per-test reset, restricted to the module under test.
    from importlib import import_module

    part = request.path.parent.name
    assert part in ("cache", "channel", "queue", "audit")
    schema = import_module(f"firm.{part}.schema")
    engine = create_engine_for(url)
    try:
        schema.drop_all(engine)
        schema.create_all(engine)
    finally:
        engine.dispose()
    return {"database_url": url}
