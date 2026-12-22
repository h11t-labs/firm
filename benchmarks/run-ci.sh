#!/usr/bin/env bash
# Each process gets a fresh database or unique S3 prefix.
set -euo pipefail
backend=$1
profile=$2
mkdir -p results
failed=()
run_case() {
  local scenario=$1
  if ! execute_case "$@"; then
    echo "::error::Failed benchmark $backend/$scenario" >&2
    failed+=("$scenario")
  fi
}
execute_case() (
  local scenario=$1
  shift
  local db="bench_${scenario}"
  case "$backend" in
    postgres)
      docker exec bench createdb -U firm "$db" || return 1
      export FIRM_BENCH_DATABASE_URL="postgresql://firm:firm@127.0.0.1:5432/$db"
      ;;
    mysql)
      docker exec bench mysql -uroot -pfirm -e "CREATE DATABASE $db" || return 1
      export FIRM_BENCH_DATABASE_URL="mysql://root:firm@127.0.0.1:3306/$db"
      ;;
  esac
  if [[ $scenario == segments ]]; then
    uv run python -m benchmarks.segments --backend "$backend" | tee "results/$backend-$scenario.jsonl"
  else
    uv run python -m benchmarks --backend "$backend" "$@" | tee "results/$backend-$scenario.jsonl"
  fi
)
if [[ $backend == minio || $backend == rustfs ]]; then
  run_case segments
fi
case "$profile" in
  smoke) run_case smoke --items 20 --workers 1 4 --maintenance --max-p99-ms 30000 ;;
  nightly|weekly|release)
    run_case pressure --boundaries --audit-pressure 500 --capacity 64 --items 2000 --workers 1 4 16
    run_case baseline --items 200 --workers 1 4 16 64 --reads 100 90 50 0 --burst --maintenance
    if [[ $profile != nightly ]]; then
      run_case small --items 100 --workers 1 4 --payload 100 --batch 1
      run_case medium --items 100 --workers 1 4 --payload 10240 --batch 100
      run_case large --items 100 --workers 1 4 --payload 61440 --batch 10
      run_case backlog --items 100 --workers 1 4 --preload 10000
      if [[ $profile == weekly ]]; then
        run_case auditsoak --soak audit --workers 4 --items 200 --duration 1800
        run_case soak --workers 4 --items 200 --duration 1800
      fi
    fi ;;
  *) exit 2 ;;
esac
if (( ${#failed[@]} )); then
  echo "Failed scenarios: ${failed[*]}" >&2
  exit 1
fi
