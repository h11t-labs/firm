#!/usr/bin/env bash
# Run separately for each provider on a dedicated, long-lived runner.
set -euo pipefail
: "${FIRM_TEST_S3_BUCKET:?set a dedicated disposable versioned bucket}"
: "${FIRM_TEST_S3_ENDPOINT:?set the provider endpoint}"
case "${1:-}" in
  minio|rustfs) provider=$1 ;;
  *) echo "usage: bash benchmarks/qualify-s3.sh minio|rustfs" >&2; exit 2 ;;
esac
export FIRM_TEST_S3_REQUIRED=1 FIRM_S3_SOAK_SECONDS=86400 FIRM_S3_OVERLOAD_SECONDS=1800
out="results/$provider-$(git rev-parse --short HEAD)-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p results
mkdir "$out"
uv run --locked python - <<'PY'
import os
from contextlib import closing
import boto3
with closing(boto3.client("s3",endpoint_url=os.environ["FIRM_TEST_S3_ENDPOINT"])) as client:
    if client.get_bucket_versioning(Bucket=os.environ["FIRM_TEST_S3_BUCKET"]).get("Status") != "Enabled":
        raise SystemExit("enable bucket versioning before qualification")
PY
uv run --locked python -m pytest -o addopts=--import-mode=importlib -s -v \
  -m backend_contract -k live_s3 --junitxml="$out/contracts.xml" \
  tests/test_s3_consistency.py tests/test_segment_protocols.py tests/test_s3_live_recovery.py \
  2>&1 | tee "$out/run.log"
uv run --locked python - "$out/contracts.xml" <<'PY'
import sys
import xml.etree.ElementTree as ET
cases = ET.parse(sys.argv[1]).findall(".//testcase")
required = {"test_live_s3_" + name for name in (
    "consistency", "packed_reopen", "process_death", "replica_cycles", "pressure", "shard_race"
)}
if not required <= {case.get("name") for case in cases if case.find("skipped") is None}:
    raise SystemExit("missing required provider evidence")
PY
git rev-parse HEAD > "$out/complete"
