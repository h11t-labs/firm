# Backend throughput and latency

Start with `audit.record` for signed events per second and the p99 of a single
acknowledged write. Check the starting event count, payload and writer count.
Then check errors, conflicts, CPU and requests per item. A fast run with lost
data fails. A short sample says little about sustainable capacity.

## Run locally

From the repository root with the development dependencies installed:

```bash
uv sync --locked
uv run python -m benchmarks --backend sqlite --items 200 --workers 1 4 --maintenance --burst > sqlite.jsonl
uv run python -m benchmarks.report sqlite.jsonl
```

| Backend | Fixture |
|---|---|
| sqlite | Temporary on-disk database, removed on exit |
| postgres, mysql | Set FIRM_BENCH_DATABASE_URL to a fresh disposable database of the selected type |
| rustfs, minio | Set FIRM_BENCH_ENDPOINT and FIRM_BENCH_BUCKET and use the SDK credential chain |
| memory | Process-local MemoryS3 simulator for correctness checks |

Use isolated test resources only. Each external SQL run requires a database
with no visible tables. S3 runs create a random `firm-bench/` prefix. The
maintenance option archives and removes benchmark data. External database
tables and bucket objects remain after the run. Dispose of the test resources
afterwards. CI uses disposable containers with loopback-only ports.

```bash
uv run python -m benchmarks --backend postgres --items 1000 --workers 1 4 16 64 --reads 100 90 50 0 --payload 1024 --batch 100 --preload 10000 > postgres.jsonl
uv run python -m benchmarks --backend rustfs --items 200 --workers 4 --soak audit --duration 1800 --max-p99-ms 500 > rustfs.jsonl
uv run python -m benchmarks.report postgres.jsonl rustfs.jsonl
```

`--preload` writes real signed audit events before timing the scenarios.
Run a fresh process for each starting size (e.g. 0, 10k, 100k, 1M or 10M).
Each subsequent worker setting uses the same growing database. The JSON
records the starting audit size. Large live preloads incur real request and
storage costs. The [offline scale fixtures](s3-performance.md) cover a million
items per module without a provider bill.

## What is timed

| Phase | Throughput denominator and checks |
|---|---|
| audit.record, lookup | Signed writes through the public API, then point reads through a new reader. Check IDs, correlations and payloads. |
| audit.group | Items committed in one SQL transaction or individually on S3. Check every group member. |
| audit.verify | Full verification of all signed events before optional soak and maintenance. |
| cache | Set, hit, miss, increments on one contended key and independent mixed reads/writes. Verify counter and return values. |
| queue | Enqueue and drain a backlog of trivial jobs. Report claim, enqueue-to-start and enqueue-to-finish latency. Check unique execution and completion. |
| queue.group | Atomic S3 batches or individual SQL submissions, then drain. |
| channel.deliver | Broadcast to one subscriber per run. Time through the final delivery, including polling. Check loss, duplicates, per-writer order and bytes. |
| dashboard | Concurrent in-process HTML requests to each module. Includes queries and rendering, excludes network and browser paint. |
| audit.archive_with_writer, prune | Archive up to 100 events to a common in-memory sink alongside one writer, then enforce guarded pruning and verify new events survive. |

Worker threads start at a barrier and issue the next call after the previous
one finishes. These are closed-loop measurements. They do not model arrival
queues from an independent fixed-rate producer. The role of workers changes
by phase. Dashboard requests and reads use the same concurrency setting as
writers. The queue drain uses explicit S3 claims and acknowledgements around
the task body, without the background worker heartbeat. SQL uses its standard
claim and execution helpers. Queue waits include the initial backlog build.

`--items` controls operations per phase. Group phases round down to whole
batches, with a minimum of one batch. Dashboard requests use at least the
worker count when enough items are available. Payload is the user data field
in bytes. Metadata, JSON and envelopes add overhead. `--burst` adds a cache
phase at ten times the first worker count. `--duration` adds repeated mixed
cache windows or, with `--soak audit`, record and readback windows. Each
window finishes before the deadline is checked. For 24 hours use
`--duration 86400` on a dedicated host with sufficient disk. Use live
backends for long runs. MemoryS3 keeps historical versions in memory.

## Interpret results

Each line is a JSON phase record or the final storage delta. Percentiles use
nearest ranks. Throughput divides items by wall time. Operation latency is
per call or whole batch. Channel operation latency measures publish, while
`publish_to_receive` measures delivery. Queue claim and delivery samples
share the phase throughput. The runner reports process CPU seconds and peak
RSS since process start. Server resource use is outside these figures.

SQL counters cover statements and commits. S3 counters cover SDK calls, SDK
retries, conditional conflicts and object body bytes, excluding LIST response
bodies and headers. Divide byte counters by logical payload bytes to estimate
amplification. Storage growth counts current S3 objects, SQLite database and
sidecars, PostgreSQL database size or MySQL table and index estimates.
Storage sampling itself is outside timed phases. A failed operation aborts
the run and yields no successful throughput for that phase. Failure counts
are diagnostic, not a steady-state error rate.

Supply `--prices prices.json` to the report command for request cost per
million items. Prices use your currency per thousand SDK calls, for example:

```json
{"get_object":0.0004,"put_object":0.005,"list_objects_v2":0.005,"delete_object":0,"delete_objects":0,"head_object":0.0004}
```

These are illustrative inputs. Missing rates leave cost blank. Transfer,
storage, retry billing and provider-specific free tiers are excluded.

## Automation

[Backend benchmarks](https://github.com/h11t-labs/firm/actions/workflows/benchmarks.yml)
uploads JSONL and Markdown reports per backend and includes a summary in each job.
Scheduled runs start after the workflow reaches the default branch.

| Trigger | Workload |
|---|---|
| Pull request | 20 items, 1 and 4 workers, maintenance, correctness and a 30 s p99 timeout ceiling |
| Nightly | 200 items, 1/4/16/64 workers, four cache mixes, a burst and maintenance |
| Sunday | Nightly plus 100 B, 10 KiB and 60 KiB payloads, batches of 1/10/100, 10k existing audit events, 30 min cache soak and offline scale tests |
| Release tag | Sunday matrix without the soak, plus offline scale tests |
| Manual | Select any of the four profiles |

The 60 KiB payload leaves room for JSON framing under the 65,535-byte signed
audit limit. A separate test checks that a 100 KiB payload is rejected.
SQL workloads share one engine with the dashboard so idle dashboard connections
do not exhaust the server's connection budget. Each scenario runs in a fresh
process with its own database or prefix. A failed scenario leaves partial results
and marks the job failed after the other scenarios have run.

The p99 ceiling checks operation latency only. Set a tighter service target
with `--max-p99-ms`. The pull request profile detects gross stalls and
correctness failures. Hosted runners vary, so small timing differences need
repeat measurements. The separate CI workflow checks request budgets and
[shared functional contracts](testing-and-contributing.md#shared-functional-contracts).

## Example local sample

macOS arm64, Python 3.14.10, temporary SQLite, 200 operations, 1 KiB payload,
batch size 10. Run with the first command above. Each row is a separate phase.

| Phase | Workers | Items/s | Operation p99 |
|---|---:|---:|---:|
| Signed audit write, empty log | 1 | 5,868 | 0.235 ms |
| Signed audit write, 400 existing events | 4 | 4,842 | 5.96 ms |
| Cache hit | 1 | 15,926 | 0.077 ms |
| Queue drain | 1 | 2,555 | 1.45 ms |
| Channel delivery (publish p99) | 1 | 6,360 | 0.254 ms |

These values are a smoke sample on one host. Use the same starting size,
hardware and sustained duration before comparing deployments.

## Audit page closure and overload

Run `python -m benchmarks --backend memory --boundaries --audit-pressure 500 --items 2000 --workers 1 4 16 --capacity 64`
on a fresh fixture. The boundary phase isolates writes 255–257 and 511–513 with unique
subjects, actors and correlations. The pressure phase schedules arrivals independently
of completion. A full **generator** window rejects an arrival without calling Firm.
Compare the requested rate against committed items/s, rejected arrivals, peak occupied
slots and final drain seconds. Latency starts at the planned arrival. A new reader
reconciles every acknowledged identity outside the timed interval. Each worker setting
uses the same growing log. These are client-side admission measurements.

Nightly and longer profiles include this workload. Weekly runs also exercise a separate
30-minute audit soak. For overload tests repeat at twice and five times the measured
sustainable rate. Keep a fixed payload and comparable hosts when comparing providers.

## S3 publication experiments

Run `python -m benchmarks.segments --backend memory --items 512 --batch 64` or
use the disposable RustFS or MinIO fixture. Compare the same prepared signed events
under individual and grouped v1 writes. The two independent experimental protocols
use a separate prefix. Slots commit by create-only PUT. Manifest writers upload a
content-addressed segment before conditionally moving the head. A new client checks
the committed sequence after each run. Each latency sample covers one input group.

The segment experiments omit v1 search projections, seals, archive and lifecycle
processing. Their cold identity index rebuild traverses every committed segment.
Use the separate reconciliation phase to measure this cost. Publication alone cannot
establish feature parity or production throughput. Neither prototype is selectable
as a storage backend.

### Packed audit slots

Run `python -m benchmarks.segments --backend memory` to compare physical
groups of 64 against the v1 writer. With 512 events of 1 KiB payload each,
the offline client recorded these calls before independent reconciliation.

| Writer | GET | PUT | LIST | Total |
|---|---:|---:|---:|---:|
| Individual v1 | 1,546 | 2,564 | 0 | 4,110 |
| Grouped v1 | 538 | 2,060 | 0 | 2,598 |
| Packed experiment | 7 | 520 | 16 | 543 |

The packed experiment publishes one segment per group, plus one immutable
reservation per entry. A fresh writer needs the previous segment to assign IDs.
Replaying an old reservation can scan forward from its original boundary.
Point lookup uses binary search. Reading all 512 events took eight GETs and
one LIST. Filtered history scans segments. Partial retirement rewrites one
segment conditionally, preserving replay coordinates and sibling bodies.
Older object versions remain subject to the bucket lifecycle.

The MinIO and RustFS jobs exercise overlapping writers and retirement. This
format stays under `experiments/packed/`. It has no production seal, archive
guard or restore integration. All deployed logs continue to use v1.
