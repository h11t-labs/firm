#!/usr/bin/env bash
# Disposable GitHub-hosted CI runner only. The runner owns the containers.
set -euo pipefail
backend=$1
case "$backend" in
  postgres)
    docker run -d -p 127.0.0.1:5432:5432 --name bench -e POSTGRES_PASSWORD=firm -e POSTGRES_USER=firm postgres:17
    ;;
  mysql)
    docker run -d -p 127.0.0.1:3306:3306 --name bench -e MYSQL_ROOT_PASSWORD=firm -e MYSQL_ROOT_HOST=% mysql:8.4
    ;;
  rustfs)
    docker run -d -p 127.0.0.1:9000:9000 --name bench -e RUSTFS_ACCESS_KEY=firm -e RUSTFS_SECRET_KEY=firm-test-secret -e RUSTFS_VOLUMES=/data -e RUSTFS_CONSOLE_ENABLE=false rustfs/rustfs:1.1.0@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620
    ;;
  minio)
    # Build the pinned community server. No registry login or floating image.
    GOBIN="$RUNNER_TEMP" go install github.com/minio/minio@v0.0.0-20260212201848-7aac2a2c5b7c
    MINIO_ROOT_USER=firm MINIO_ROOT_PASSWORD=firm-test-secret \
      "$RUNNER_TEMP/minio" server --address 127.0.0.1:9000 --console-address 127.0.0.1:9001 \
      "$RUNNER_TEMP/minio-data" >"$RUNNER_TEMP/minio.log" 2>&1 &
    ;;
  sqlite) exit 0 ;;
  *) exit 2 ;;
esac
for attempt in {1..90}; do
  case "$backend" in
    postgres) docker exec bench pg_isready -h 127.0.0.1 -U firm && exit 0 ;;
    mysql) docker exec bench mysql -h127.0.0.1 -uroot -pfirm -e 'SELECT 1' && exit 0 ;;
    rustfs|minio)
      if uv run python - <<'PY'
import os
import boto3
from botocore.config import Config
s3=boto3.client("s3",endpoint_url=os.environ["FIRM_BENCH_ENDPOINT"],config=Config(retries={"total_max_attempts":1}))
s3.create_bucket(Bucket=os.environ["FIRM_BENCH_BUCKET"])
PY
      then exit 0; fi ;;
  esac
  sleep 2
done
exit 1
