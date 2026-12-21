#!/usr/bin/env bash
# Run only on a disposable Actions runner after start-services.sh minio.
set -euo pipefail
[[ "${GITHUB_ACTIONS:-}" == true ]]
root=$(mktemp -d "$RUNNER_TEMP/firm-cluster.XXXXXXXX")
export FIRM_REJOIN_CHECKPOINT="$root/versions.json"
export MINIO_ROOT_USER="$AWS_ACCESS_KEY_ID" MINIO_ROOT_PASSWORD="$AWS_SECRET_ACCESS_KEY"
export FIRM_TEST_S3_BUCKET=firm-failover FIRM_TEST_S3_REQUIRED=1
export FIRM_TEST_S3_ENDPOINT=http://127.0.0.1:19000
export FIRM_TEST_S3_PEERS="http://127.0.0.1:19001 http://127.0.0.1:19002 http://127.0.0.1:19003"
pids=()
drives=()
cleanup() {
  for pid in "${pids[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  wait || true
}
trap cleanup EXIT
for n in 0 1 2 3; do
  mkdir "$root/data$n"
  drives+=("http://127.0.0.1:1900$n$root/data$n")
done
start_node() {
  local n=$1
  "$RUNNER_TEMP/minio" server --address "127.0.0.1:1900$n" --console-address "127.0.0.1:1910$n" \
    "${drives[@]}" >>"$root/node$n.log" 2>&1 &
  pids[$n]=$!
}
wait_ready() {
  local n=$1
  for attempt in {1..90}; do
    if curl --silent --fail --max-time 2 "http://127.0.0.1:1900$n/minio/health/cluster" >/dev/null; then
      return
    fi
    sleep 1
  done
  tail -n 25 "$root"/node*.log
  return 1
}
for n in 0 1 2 3; do start_node "$n"; done
for n in 0 1 2 3; do wait_ready "$n"; done
uv run python -m benchmarks.failover seed
kill -KILL "${pids[3]}"
wait "${pids[3]}" || true
unset 'pids[3]'
wait_ready 0
uv run python -m benchmarks.failover degraded
start_node 3
wait_ready 3
uv run python -m benchmarks.failover rejoined
uv run python -m pytest -q tests/test_s3_consistency.py -k live_s3
