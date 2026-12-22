# S3 performance at one million items

A large backlog is feasible to store, but the cost of operating it depends on
which paths you use. The queue dashboard reads a few objects. Without a refreshed
[priority index](s3-backends.md#cold-queue-workers), a fresh worker reads all
active metadata pages to choose the highest priority job. Prefer
long-running workers and multiple smaller queues for independent workloads.
For high rates, compare against SQL under your own workload before deployment.

## Reproduce

Run from the repository root with the development environment installed.

```bash
uv sync --locked
uv run python -m pytest -s tests/test_s3_workloads.py tests/test_s3_resilience.py
FIRM_S3_SCALE=1 uv run python -m pytest -s tests/test_s3_workloads.py
FIRM_AUDIT_SCALE=1 uv run python -m pytest -s tests/audit/test_s3_scale.py tests/audit/test_s3_lifecycle_scale.py
```

The regular suite exercises 513 items per module and checks call budgets and
outcomes. The scale flags select separate offline million-item fixtures.
Allow memory for a million Python dictionary entries and their payloads,
and temporary disk space for the audit fixture. No credentials are required.
For provider checks, follow the [RustFS guide](testing-and-contributing.md#running-against-s3-rustfs).

## What the numbers mean

One local run on macOS arm64, Python 3.14.10. Cache, queue and channel use the
production adapters against a single-threaded, in-memory S3 double with conditional
writes, opaque revision tags and indexed LIST pagination. Request counts include
misses. Byte counters cover object bodies only. Local times include Python,
serialization and the test double, including its first LIST index construction.
They exclude network, SDK retries, server overhead and storage latency.
Do not use these times as AWS, MinIO or RustFS capacity estimates. Only operation
counts and correctness are asserted in CI. Repeated samples use nearest ranks.

### One million cache keys

Each distinct key stores its integer index. A new adapter reads every thousandth
key. The expiry pass advances the clock by 15 days and removes all entries.

| Operation | LIST | GET | PUT | DELETE | Local time |
|---|---:|---:|---:|---:|---:|
| Write all keys | 0 | 1,000,000 | 1,000,000 | 0 | 7.03 s |
| 1,000 point reads | 0 | 1,000 | 0 | 0 | 4.46 ms |
| First dashboard page | 1 | 25 | 0 | 0 | 283 ms |
| Expire all | 1,000 | 1,000,000 | 0 | 1,000,000 | 3.16 s |

The dashboard reads 25 complete objects even though only metadata is displayed.
Large values increase transfer costs. The sweep checks individual ETags to
protect concurrent replacements. Schedule it separately from dashboard refresh.

### One million queued jobs

7,813 batches of up to 128 jobs with one integer argument each. All jobs
are immediately eligible at equal priority. The cold worker has no cached pages.
The warm worker reuses unchanged page candidates. Additional workers or frequent
updates increase the number of GETs. This workload samples claims and completions,
without executing a million handlers.

| Operation | LIST | GET | PUT | DELETE | Local time |
|---|---:|---:|---:|---:|---:|
| Publish all batches | 7,813 | 31,250 | 1,007,813 | 0 | 8.45 s |
| First dashboard page | 2 | 3 | 0 | 0 | 1.41 ms |
| Cold claim without index | 8 | 7,817 | 1 | 0 | 5.95 s |
| Refresh priority index | 8 | 7,813 | 1 | 0 | 7.27 s |
| Cold claim with index | 8 | 5 | 1 | 0 | 229 ms |
| Next claim | 8 | 4 | 1 | 0 | 6.76 ms |
| Renew once and acknowledge twice | 0 | 3 | 3 | 2 | 0.57 ms |
| Argument sweep, dry run | 1,000 | 7,813 | 0 | 0 | 1.80 s |

The cold claims and refresh come from a separate offline rerun under concurrent
test load. Compare requests and bytes across runs, as timings depend on the host.
The first cold claim read 238,496,260 bytes. After the warm sample and two
acknowledgements, a refresh read 238,436,150 bytes and wrote 185,645 bytes.
A new adapter then read 250,825 bytes to claim job 103. The warm second claim
read 60,170 bytes. ETag lengths depend on the provider. Priority mix, scheduling
and churn can force the indexed worker to inspect every active page.
Even a warm worker lists the whole page directory. An argument sweep also
lists each remaining payload. Limit sweep frequency and avoid running one per replica.

### One million messages on one topic

One subscriber starts before the first publication and waits until all messages
have been committed. Each message contains a decimal sequence number. The test
checks every delivery in order, polls when idle, then advances the clock two
days and trims the backlog. Automatic trimming is disabled for this workload.
The default auto-trim setting can add reads and writes to older pages.

| Operation | LIST | GET | PUT | Local time |
|---|---:|---:|---:|---:|
| Publish individually | 1,000,000 | 1,007,812 | 1,000,000 | 209.66 s |
| Dashboard, one topic | 2 | 1 | 0 | 18.89 ms |
| Deliver all messages | 0 | 7,813 | 0 | 3.44 s |
| Idle poll | 0 | 1 | 0 | 0.065 ms |
| Trim all messages | 9 | 7,813 | 7,813 | 1.16 s |

This table uses the same offline rerun under concurrent test load.
Publishing these short messages rewrote about 3.23 GB of page bodies. Catch-up
read 49.5 MB. Message size and how often the listener polls affect these totals.

### Repeated operations

Historical timings before the cursor and priority index changes.
100 consecutive samples per row, in milliseconds. Claim samples use distinct
jobs after two initial claims. Each idle poll checks the existing subscription.

| Operation | p50 | p95 | p99 |
|---|---:|---:|---:|
| Warm cache dashboard | 0.302 | 0.347 | 0.427 |
| Warm queue claim | 7.65 | 9.69 | 15.73 |
| Idle channel poll | 0.0171 | 0.0174 | 0.0209 |

### One million audit events

The separate audit fixture bulk-loads canonical event bodies into a random-access
file and uses production page and index codecs. It measures read and maintenance
paths. It does not time a million individual audit writes.

| Cold operation | Requests |
|---|---:|
| Lookup by id | 2 |
| Lookup by subject | 6 |
| Latest 25 | 27 |
| Action or related-object filter | 31 |
| Dashboard | 37 |
| Dashboard with related-object filter or archived events hidden | 38 |
| Retention with no expired events | 15 |

The dashboard measurement has no archive batches. Hiding archived events on
a populated archive can require listing all event keys.

The lifecycle workload makes 512 events expire, archives 256, prunes only those
and interrupts the second archive. It restarts with four writers adding 64
events each, verifies the resumed manifest and both archive contents, then
validates live counts and ordering after another restart.

| Lifecycle phase | Requests in this run |
|---|---:|
| Archive | 569 |
| Guarded prune | 809 |
| Interrupted archive | 542 |
| Resume alongside four writers | 2,878 |
| Prune after restart | 562 |
| Cold validation | 274 |

Concurrent request counts vary with contention. The test uses ceilings for
these phases. Separate regression tests exercise simultaneous cron ticks,
overlapping argument sweeps and publications, failed writes, expired leases,
result fencing, CLI commands and authenticated SQL/S3 dashboard routes.
The live integration suite checks these provider primitives on a small,
isolated prefix. It never uses the million-item fixture against a real bucket.

## Verify a shared S3 endpoint

Run `pytest tests/test_s3_consistency.py -rs` with the live test bucket and endpoint
from the integration setup. For a distributed deployment set `FIRM_TEST_S3_PEERS`
to a space-separated list of trusted node URLs serving that same disposable bucket.
Each client races creation and replacement, then checks immediate GET, HEAD and LIST
visibility and stale writer rejection. Without peers the test uses independent clients
against a single endpoint. A single-node pass cannot establish failover behavior.

The queue accepts an optional positive `max_publishers` per S3Queue instance.
Excess concurrent calls raise BlockingIOError before uploading arguments. The S3 queue
dashboard reports local active and rejected publication calls, including batches and
cron ticks. A dashboard in another process has its own counters. The setting does not
limit stored jobs or worker concurrency.
