#!/usr/bin/env bash
# Run only against the disposable services created by start-services.sh in CI.
set -euo pipefail
case "$1" in
  sqlite) target=sqlite ;;
  postgres)
    docker exec bench createdb -U firm firm_contracts
    export FIRM_TEST_PG_URL=postgresql://firm:firm@127.0.0.1:5432/firm_contracts
    target=postgres ;;
  mysql)
    docker exec bench mysql -uroot -pfirm -e "CREATE DATABASE firm_contracts"
    export FIRM_TEST_MYSQL_URL=mysql://root:firm@127.0.0.1:3306/firm_contracts
    target=mysql ;;
  rustfs|minio)
    export FIRM_TEST_S3_REQUIRED=1 FIRM_TEST_S3_BUCKET=firm-contracts
    export FIRM_TEST_S3_ENDPOINT="${FIRM_BENCH_ENDPOINT:?}"
    uv run python - <<'PY'
import os
import boto3
s3 = boto3.client("s3", endpoint_url=os.environ["FIRM_TEST_S3_ENDPOINT"])
bucket = os.environ["FIRM_TEST_S3_BUCKET"]
s3.create_bucket(Bucket=bucket)
s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
PY
    target=live_s3 ;;
  *) exit 2 ;;
esac
uv run python -m pytest tests -m backend_contract -k "$target" -o addopts=--import-mode=importlib -q -rsP
