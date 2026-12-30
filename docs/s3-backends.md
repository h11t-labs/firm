# S3 cache, channels and queues

> **Alpha** applies to the S3 queue, cache, channels and [primary audit storage](audit/s3-and-archives.md).
> Use these backends for pilots. APIs and object layouts may change. Test recovery
> and sustained load on your S3 provider before relying on them for critical work.
> SQL backends and archive-only destinations are outside this designation.
>
> Firm emits a `RuntimeWarning` when the process first opens a primary S3 backend
> in any environment. Imports and archive-only use do not trigger it.

The adapters use an existing bucket without a database or local volume.
Install only the modules you need. Each extra supplies the optional S3 client.

```bash
pip install "firm-cache[s3]" "firm-channel[s3]" "firm-queue[s3]"
```

All three accept `bucket`, `prefix=`, `region=`, `endpoint_url=` and `client=`.
The default prefixes are `firm-cache`, `firm-channel` and `firm-queue`.
Use a separate prefix per environment. Keep the bucket private and grant writes
only to trusted producers and workers. A queue writer can submit arguments to
registered jobs. Use the SDK credential chain. Injected clients stay caller-owned.

## Publisher limits and retries

One queue instance serializes publication after preparing arguments. It also
coordinates local claims separately so job execution can still run concurrently.
Other instances compete through conditional S3 writes. Publishers back off with
jitter after losing a sequence. A successful enqueue still waits for the S3 commit.
An S3 audit adapter takes one turn at a time for individual and grouped publication.
Explicit batches still stage their objects concurrently. Admission limits count
waiting calls. Independent adapters continue to use conditional page writes.
Cache, channel and queue updates use a bounded set of local locks to reduce
contention on frequently updated keys.

Pass `max_publishers=8` to `S3Queue`, `S3Channel`, `S3Cache` or the audit
`S3Storage` adapter to admit up to eight concurrent publications **per instance**.
The default is unlimited. Size the limit using measured latency and throughput
on your endpoint. Four independent pods with one such instance each can have
32 publications in flight. A slow consumer can still accumulate a durable queue backlog.

- A saturated adapter raises `BlockingIOError` before submitting that publication.
  Apply bounded retries with jitter or return backpressure to the caller.
- A queue batch or audit group takes one slot including individual fallback.
  Each broadcast, cache set or counter update takes one slot. Cache multi-writes
  take one slot per set_multi call. A fetch can read and compute
  before its set is admitted. Deletes, maintenance and SQL outbox staging are separate.
- `publisher_status()` and the dashboard show active, limit and rejected counts
  for the local instance only. A standalone dashboard cannot observe producer
  counters in another pod. Counters reset on restart.
- An interrupted network call can already have committed. For audit, durably
  store the original prepared bytes upstream and replay those exact bytes.
  Check queue, counter and channel state before resubmitting. A subscription
  can catch up across an outage within retention while its process stays alive.
  A restarted subscriber starts at the current cursor.

## Beta qualification

Beta requires an eight-hour replica test on each provider, a successful
multi-node failover exercise and sustained overload tests. Keep the alpha
warning until all three checks pass. The 24-hour test is a separate requirement
for general availability (GA).

On 30 December 2026, both providers passed `test_live_s3_replica_cycles`
in parallel on a single Mac using separate Docker containers and versioned
buckets. The tested code corresponds to [PR #110 at e5d3d89](https://github.com/h11t-labs/firm/commit/e5d3d894f76681ecc9ef68f83a78e817cd72d8fe).
The durations below exclude final reconciliation and cleanup.

| Provider | Sustained load | Cycles | Audit events reconciled |
| --- | ---: | ---: | ---: |
| MinIO (7aac2a2c5b7c) | 8h 00m 09s | 1,689 | 81,072 |
| RustFS 1.1.0 | 8h 00m 20s | 1,796 | 86,208 |

Both runs verified cache counters, queue deliveries, channel ordering and
audit history with four concurrent producers. The final scan matched every
producer sequence. These runs did not exercise sustained overload.
The separate [MinIO failover rerun](https://github.com/h11t-labs/firm/actions/runs/52647292881/job/162925764517)
passed the seed, degraded and rejoined checks on the same revision.

The PR matrix exercises competing writers, crash recovery after a committed
audit page, expired queue claims, counter persistence and channel catch-up on
MinIO and RustFS. The RustFS job also stops and restarts its disposable server
with clients connected. Both providers receive ten bursts of eight concurrent
writes per adapter with one slot. Tests reconcile accepted operations and
rejections against stored data. A separate four-process MinIO cluster on one
runner loses a server, continues on a surviving endpoint and checks committed
data through the restarted node. Before restarting the server, the test
freezes writes and captures the survivor's latest versions and delete markers.
The candidate stays out of service until two consecutive LIST and unpinned GET
passes match that inventory. A timeout fails the test. Application assertions
then run once, followed by cross-node conditional write tests.
In [a MinIO failover run](https://github.com/h11t-labs/firm/actions/runs/50898105157/job/157111252747)
the restarted endpoint returned counter 1 after the survivor verified 2, even
after the probe had caught up. This is a stale read, with no evidence yet of
permanent loss. Keep recovering nodes out of application traffic until the
provider can guarantee current reads and conditional writes across keys.
For a small versioned prefix, pause all writers and maintenance. Keep the
candidate out of the load balancer. Run this read-only diagnostic per prefix
with two direct endpoints, using an account allowed to list versions and read
objects. It scans version history and reads current objects in full.

```bash
python -m firm._core.s3.rejoin my-bucket firm-queue/ --source https://survivor.example --candidate https://returning.example
```

A failure means keep the node isolated. A match is a point-in-time check.
Require provider recovery and quorum checks too. Firm cannot isolate nodes
behind your load balancer. This test does not exercise host or network failure.

Weekly runs repeat concurrent producer cycles and overload bursts for five
minutes each. For beta, run the live replica and pressure tests against each
dedicated versioned test bucket with the settings below. Use the same bucket,
endpoint and credential variables described in the GA instructions.

```bash
FIRM_TEST_S3_REQUIRED=1 FIRM_S3_SOAK_SECONDS=28800 FIRM_S3_OVERLOAD_SECONDS=1800 \
  uv run --locked python -m pytest -sv tests/test_s3_live_recovery.py \
  -k 'live_s3_replica_cycles or live_s3_pressure'
```

On 30 December 2026 both providers passed the eight-hour replica runs and
the separate 30-minute pressure runs (local pressure revision `e8aec06`).
These results predate the new cache batch and queue admission protocols.
Repeat qualification on the final candidate before promoting S3 to beta.

## General availability

Before promoting beta to GA, repeat the provider checks on the release
candidate with a continuous 24-hour run per provider. Keep the beta failover
and overload requirements. On a dedicated long-lived runner, set
`FIRM_TEST_S3_BUCKET`, `FIRM_TEST_S3_ENDPOINT` and SDK credentials as described
in [testing](testing-and-contributing.md). Use a separate deployment and run
for each provider. Replace `minio` with `rustfs` for the RustFS run.

```bash
bash benchmarks/qualify-s3.sh minio
```

The runner checks versioning, runs 24 hours of growing replica cycles, streams
all remaining audit bodies to verify each producer's sequence, then exercises
30 minutes of eight-way bursts with one available publication slot. It also
checks restart recovery, cross-worker claims and experimental packed replay.
Budget extra time for the final scan and cleanup. Store the XML, log and
completion SHA under `results/` with the provider version and deployment
description. A short CI pass does not qualify as a 24-hour run.

Use a dedicated versioned bucket with room for all cycles until fixture cleanup.
Each cycle opens four independent producers, checks ordered delivery per producer,
drains and compares job identities, verifies audit actions and checks the counter
with fresh readers. Cycles reuse one prefix and log ID. Each checkpoint checks
cumulative audit and counter totals plus the latest batch of audit actions.
The subscriber starts at the current tail. Queues drain between cycles, so run
the separate backlog benchmarks too. The offline regression crosses both the
128-item queue/channel boundary and the 256-event audit boundary.

At both stages, require zero missing confirmed writes,
no duplicate audit events after prepared replay, no stale claim acknowledgements
and recovery without restarting healthy clients. Queue handlers must remain idempotent.

## Cache

Set `local_cache_bytes` to retain that many bytes of encoded S3 values per instance.
The default is zero. Reads validate the ETag with a conditional GET. A 304 saves
the transfer while still checking expiry locally. This does not save requests.

```python
from firm.cache import S3Cache

with S3Cache("my-bucket", max_age=3600) as cache:
    cache.set("rate", 0, unless_exist=True)
    total = cache.increment("rate")
    values = cache.get_multi(["rate", "last"])
```

Each normalized key maps to one object under `entries/v1/`. The key name is hashed.
Values use the same coders and optional `encrypt_key=` as the SQL cache. Set the same
age and coder options on all clients. Expired entries read as misses. Run `expire()`
to reclaim them. Both `expire()` and `clear()` scan this namespace and delete only
the version they read. A concurrent replacement survives. Set `max_size` (estimated bytes) or `max_entries` and call
`cache.expiry.run_once()` to remove up to `expiry_batch_size` expired entries first,
then the oldest insertions until the limits are met. Replacements retain FIFO position.
Older objects use their creation timestamp and encoded value length as estimates.
Each pass lists all keys. Expiry and overview scans reuse metadata for up to
10,000 entries when the listed ETag still matches. They check age again on
every pass and condition deletion on that version. No values are cached by
this optimization. Limits and automatic passes are opt-in. Use `background_expiry=True` with `expiry_interval` in seconds or
`auto_expire=True` for probabilistic passes after writes. Pending triggers coalesce.
Concurrent mutations can leave the cache above a limit until a later pass.
Use `firm-cache s3 --bucket my-bucket --max-entries 5000 --batch-size 100 trim`
or supply `--cache-s3-max-entries` and/or `--cache-s3-max-size` to firm-ui.

### Cache batches and searchable names

`set_multi` and `delete_multi` stage old and new values at each key. A single
conditional decision under `cache-batches/v1/` makes the batch visible.
`fetch_multi` computes all misses before publishing them together. Concurrent
callers can still compute the same default. `get_multi` checks revisions on
a second pass and retries if they changed. Multi-key reads evaluate expiry
at one instant, before computing defaults. Expiry scans skip pending batches.
A later write to a key can resolve an interrupted batch. A miss requires additional reads
to check deletion revisions. Each deletion updates one of 256 small revision
objects under `cache-deletes/v1/`. These persist across expiry and clear.
After 16 unsuccessful checks the read raises `ObjectConflict`.

When both encoded versions together exceed 16 MiB, Firm stages each version
in a separate temporary object. Each encoded entry must still fit individually.

Readers follow the decision even if a publisher stops before cleanup. A
conflicting writer can abort an unfinished batch, causing the publisher to
raise a conflict. Interrupted or aborted batches may leave decisions
and temporary values. Do not expire those objects independently of their entries
or remove deletion revisions while clients are running. Upgrade all readers,
writers and maintenance processes together or choose a fresh cache prefix.

Set `searchable_keys=True` on writers and inspectors to use
`cache.inspect_page(pattern="user:123:*")`. Enable `--cache-s3-searchable-keys`
on firm-ui for the same filter. Searches can scan the whole prefix. Only keys
written with this option have names. Normalized names are stored as reversible
base64 even with value encryption. Leave this off for sensitive identifiers.

## Channels

```python
from threading import Event
from firm.channel import S3Channel

received = Event()
with S3Channel("my-bucket", message_retention=300) as channel:
    channel.subscribe("updates", lambda data: received.set())
    channel.broadcast("updates", b"refresh")
    received.wait(5)
```

Both channel backends support `broadcast_many(topic, payloads)` for 1–128
ordered messages. SQL uses one transaction. S3 publishes one page with a
conditional write, sealing the preceding page first if necessary. A batch
occupies one publisher slot and must fit the object size limit after encoding.

Listeners read directly from the cursor page. A quiet subscription takes one
GET per poll. A poll processes up to 64 pages per topic and wakes immediately
if it hits the cap. Auto-trim samples an older page uniformly on each broadcast.
Schedule explicit trim passes when expiry deadlines matter.

Each subscription starts at the last committed sequence on that topic. A background
listener polls each subscribed topic every second by default. Callbacks receive bytes
in commit order. Subscriber cursors live in memory. Restarting a subscriber does
not replay messages and a subscriber that falls behind retention may miss messages.
By default a broadcast trims the current page and at most one older page. Call `trim("updates")`
for an idle topic or `trim()` to scan all topics. Empty topics retain their sequence.
Set `trim_batch_size` (CLI `--batch-size`) to bound deletions per manual pass and
per automatically visited page. The default manual pass trims every expired message.

## Queue

```python
from firm.queue import S3Queue, job

@job(queue="reports", attempts=3)
def build_report(number):
    print(number)

with S3Queue("my-bucket", name="reports") as queue:
    ident = queue.enqueue(build_report, 42)
    queue.run_once()
```

Import the decorated jobs in every worker process. Use `queue.enqueue_at(when, job, ...)`
or `queue.enqueue_in(delay, job, ...)` for scheduled work. Bind decorated jobs with `from firm.queue import use_s3` and
`with use_s3(reports, emails):` using distinct queue names. Inside this scope,
`job.enqueue()`, `enqueue_in()` and `enqueue_at()` route to the matching S3 queue.
An unknown name fails before submission. Outside the scope the default is SQL.
The scope follows async tasks. Enter it separately in new application threads.
S3 workers bind their own queues during execution, including nested enqueues. Lower priority numbers run first,
then lower ids. For continuous processing call `worker = queue.worker()`, then
`worker.start()`. Call `worker.stop(timeout=None)` before closing the queue.

Delivery is at least once. Make handlers idempotent. Workers renew their claim
every third of `lease_seconds` (default lease 300 seconds). Another worker may take
over after expiry. A stale claim cannot acknowledge its successor or undo external
effects of a handler. Keep worker clocks synchronized. Reported exceptions use the
job retry policy. Worker crashes allow redelivery without consuming a retry attempt.
Use `failed()` to inspect exhausted jobs and `retry(id)` or `discard(id)` to resolve
them. Successful jobs leave the queue immediately by default.
Workers await async handlers. Call `run_once()` from a synchronous worker thread.
### Worker and operator parity

Use `S3Worker(reports, emails, threads=4)` for named queues in priority order, or
`queue.worker(threads=4)` for one queue. Each lane claims one job. A poll waits for
all lanes before the next cycle. Register worker_start, worker_stop and worker_exit
through the standard hooks. Continuous workers register a heartbeat every 30 seconds.
The dashboard and `workers` command show workers seen within 90 seconds. Job leases
remain independent of heartbeat status. One-shot calls have no persistent registration.

Use `queue.drain(limit=100)` or `firm-queue s3 --bucket my-bucket drain --import myapp.jobs`
to drain ready jobs. Continuous `work` accepts `--threads` and `--polling-interval`.
Both commands accept `--queues urgent,default` for explicitly ordered queue names.
This overrides the group name. Quote selectors such as `--queues 'urgent,reports-*'`.
Prefixes expand alphabetically against imported jobs and persistent queue
names. Publishing records the queue name in clear text under `queue-names/v1/`.
List them with `firm-queue s3 --bucket my-bucket queues`. For old, idle queues
run `firm-queue s3 --bucket my-bucket --name reports register` once. Wildcard
workers refresh discovery every 30 seconds. Import job implementations on
workers even when the queue name is already registered.
A bare `--queues '*'` ranks eligible jobs across those queues by priority and
creation time. Older jobs without a creation time use the due time. For Python
workers pass `S3Worker(first, second, global_priority=True)`. Global selection
uses ETag-validated priority bounds and checks the winning rank again before
claiming. A lost claim triggers a new ranking pass. A job arriving after the
last check can still race a claim across independent objects. Use
`retry-all` to requeue failed jobs across all pages, preserving active claims.
Use `jobs --state failed` or the dashboard filter for ready, scheduled, claimed,
blocked, failed or finished jobs. Filters may scan all pages. By default only the exception class is shown.
Use `S3Queue(diagnostics=True)` or `firm-queue s3 --diagnostics` to record
bounded error text on workers and inspect details on clients. Enable
`--queue-s3-diagnostics` on firm-ui for job details with arguments, retained
results and recorded errors. These fields may contain secrets. Restrict access.
The explicit `summary` scan reports counts and time since the oldest ready job became
due. `queue.size()` and `queue.latency()` also scan metadata. Concurrency-group
status is observed at read time. Clearing ready jobs rechecks each page conditionally
and leaves owned jobs, including expired claims awaiting takeover, alone.

### Queue operations

`queue.enqueue_many([(build_report, (42,), {}), (build_report, (43,), {})])`
publishes 1–128 jobs together using one conditional metadata write. Argument uploads
are staged first. A batch that needs a fresh page leaves a gap in job IDs.
This guarantee covers a single queue. A SQL transaction or another S3 object
cannot commit atomically with the batch.

Pass a sequence of `firm.queue.scheduler.RecurringTask` instances to
`queue.tick(tasks)` or use `work --tasks myapp.jobs:tasks`. Workers poll the
schedule every five seconds. The latest UTC cron period per task key commits
with its job and survives restarts. Missed periods are not backfilled.
The dashboard shows the last published schedule even after a task is removed.
Watermarks share a 64 KiB budget per queue. Pages carrying watermarks retain metadata.

Use the same decorator concurrency options as SQL. Permits are shared across
queues in one bucket and prefix by group and key. Configure identical limits
for a shared key. Immediate jobs reserve capacity at enqueue. With a full
group, discard returns `None` and block keeps the job waiting. Batch IDs
include accepted jobs only. Each slot goes to one waiting reservation in
priority order, with equal priorities served in registration order. A failure
while uploading arguments releases reservations. Scheduled jobs compete when due. Workers recheck
capacity at claim. On expiry, the adapter scans the affected queue's pages
to distinguish published jobs from abandoned reservations, including waiters.
Only reservations backed by a published job are renewed. Manual retries use
the same admission path and wait if the group is full, even with a discard
policy for new jobs. Upgrade queue producers and workers together. A heartbeat
renews the permit and job lease at one third of the shorter duration.

Set `preserve_finished_jobs=True` or `--preserve-finished-jobs` to retain
completion metadata without serializing handler output. The result reads as
`None` unless `keep_results` is enabled. Use `queue.clear_finished(older_than=age,
batch_size=500)` with a timedelta or `clear-finished --older-than 86400` in
seconds. Each invocation removes at most one batch. `queue.discard_job(id,
state="scheduled")` rechecks state at write time and refuses owned jobs.
CLI `discard ID --state scheduled` defaults to failed jobs if the flag is omitted.

Use `queue.set_paused(True)` to stop new polls from claiming work. Claims already
in progress can finish. Use `keep_results=True` on workers or `work --keep-results`
to retain tagged JSON results up to 32 KiB encoded per job. Unsupported or oversized
results follow the failure and retry policy. Retrieve them with `queue.result(id)`
and explicitly remove them with `queue.forget(id)`. The default dashboard exposes status and deletion only. CLI actions include `pause`, `resume`, `result ID` and `forget ID`.


## Dashboard and CLI

```bash
pip install "firm-ui[s3]"
firm-ui --queue-s3-bucket my-bucket --queue-s3-name reports --cache-s3-bucket my-bucket --cache-s3-max-age 3600 --channel-s3-bucket my-bucket --channel-trim-retention 300
firm-queue s3 --bucket my-bucket --name reports stats
firm-queue s3 --bucket my-bucket --name reports work --import myapp.jobs --once
firm-cache s3 --bucket my-bucket --max-age 3600 stats
firm-channel s3 --bucket my-bucket --retention 300 stats
```

Set `--s3-region` and `--s3-endpoint` on firm-ui, or `--region` and `--endpoint-url`
on module commands. Override prefixes with `--queue-s3-prefix`, `--cache-s3-prefix`
and `--channel-s3-prefix` (module commands use `--prefix`). Match retention settings
to the application before using cleanup. Cache expiry defaults to two weeks and
channel retention to one day. With the Python API pass configured instances as
`build_dashboard(queue_s3=queue, cache_s3=cache, channel_s3=channel)`.
The dashboard closes these adapters when closed.

On a multi-part overview, each refresh checks the latest S3 queue page and
pause flag (one LIST and two GETs). Failures on earlier pages need an explicit
totals scan. A read failure shows unknown status. Cache and channel storage
stay unchecked on the overview. Publisher counters cover the attached
instances only. Open the queue and select **Show worker heartbeats** for
worker presence, host, PID, registration time and shard preferences.

Use `jobs --search TEXT`, `--class-name NAME` or `--exception TYPE` for job
filters, and `detail ID` or `queue.job_detail(id)` for a single metadata record.
The dashboard supports selected failed-job retries and discards, and groups
classes and exceptions on the totals view. Cache size and age filters apply
within each directory page. Hash prefix lookup works without enabling searchable names. Choose a topic hash to inspect message
timestamps and sizes across pages and filter by UTC time range.

The S3 tab at `/s3` shows up to 25 rows at a time with auto-refresh off by default.
CLI `stats` returns the same metadata as JSON.
Choose **Calculate totals** or CLI `summary` for an explicit full namespace scan.
Totals are observations across multiple objects and may move during concurrent writes.
The totals page disables automatic refresh. It also shows up to 25 recent cache
entries or the 25 busiest channels and most recent messages, all from the same
scan. These views display hashes, timestamps and sizes, never raw payloads.
Use `cache.overview(limit=25)` and `channel.overview(limit=25)` for the same
summaries. The normal queue view loads worker presence only on request. Pass the next cursor to `stats --cursor`.
Queue lists read only metadata. Cache and channel views fetch one object per
displayed key or topic, showing hashed identifiers and omitting payloads.
A topic sequence is a high-water mark with possible gaps. Message counts cover
only its latest page. Use queue `retry ID` or `discard ID` for failed jobs, cache
`expire` or `clear`, and channel `trim` in the CLI or dashboard. Cleanup scans the
entire selected namespace. Protect the dashboard with [authentication](ui.md).


## Limits and failure handling

Check the [million-item performance measurements](s3-performance.md) for request
counts, transfer sizes, cold-start behavior and reproducible commands.

Topics and queues use `topics/v2/` and `queues/v2/` for the first page, with
additional pages under `topics/v2-pages/` and `queues/v2-pages/`. This replaces
the unreleased single-object prototype. Each page holds up to 128 sequence
numbers. Topics can roll over sooner near 256 KiB. Each encoded object is
limited to 16 MiB. Keep payloads small. A worker lists metadata pages to
select by priority, reusing unchanged page candidates until the next due time.
A new worker reads every active metadata page. Empty sealed pages retain
zero-byte fences, so listing cost grows with history. Use low-rate workloads.

Job arguments live in separate `arguments/v1/` objects. Acknowledgment and
discard remove them after committing metadata. An interruption between writes
can leave an unreferenced object. Run `queue.sweep_arguments()` or CLI `sweep`
to count safe candidates. Pass `dry_run=False` or `sweep --apply` to remove them.
Set `work --sweep-interval 3600` for hourly cleanup on one worker. This lists all
arguments and reads corresponding metadata pages. Only numbered slots already
passed by the publication cursor are eligible. Unpublished tail slots wait
for later writes. Older unnumbered objects are skipped. Never expire live arguments.
On versioned buckets configure lifecycle cleanup for noncurrent versions only.
Grant ListBucket, GetObject and PutObject, plus DeleteObject for queue and cache.

Require strong read-after-write consistency, conditional PUT with `If-Match` and
`If-None-Match`, and conditional DELETE for the cache. Cleanup across keys needs LIST.
Conflicting mutations retry up to 32 times. Network errors may leave the outcome
unknown. Check the resulting state before repeating an increment, enqueue or broadcast.
Use SDK clients with automatic retries disabled for these writes. The built-in
client uses one attempt. Cache reads through `get` and `exist` report storage or
decoding errors via `on_error` and return a miss. A normal `fetch` reports and
raises the error to avoid overwriting unreadable data. Use `force=True` to
explicitly bypass the read. Writes propagate errors.

See [audit storage and archives](audit/s3-and-archives.md) for the separate
append-only, indexed audit layout.


## Choosing a backend

| Operation | PostgreSQL | S3 |
|---|---|---|
| Cache eviction | Indexed candidates and estimated size | Explicit or opt-in object scan with conditional deletion |
| Channel delivery | Commit grace handles transaction ordering | Conditional publication orders each topic |
| Decorated jobs | Process-wide SQL runtime | Scoped queues via `use_s3` |
| Worker selection | SQL queue selectors and supervisor | Persistent name discovery, wildcard selectors, threads or independent pods |
| Concurrency | Admission at enqueue or scheduled promotion | Immediate reservation at enqueue, scheduled admission at claim |
| Claimed job recovery | Process registration and reaping | Renewable lease with fenced acknowledgement |
| Job operations | Ready, scheduled, claimed, failed, blocked and finished | Same filters, computed at read time. Retaining results is opt-in |
| Audit querying | `log.search()`, `log.count()`, `log.detail()`, `log.stats()` | Same methods and filters |
| Business transaction | Audit insert on the caller's connection | Optional SQL outbox with delayed publication |
| Multiple keys | Transactions where supported by the API | One conditional decision for cache batches |

S3 has no cross-object snapshot or rollback. The standalone adapters need no SQL
database. When an application requires atomicity with its business transaction,
use the SQL path or stage an audit event with the existing transactional outbox.
The SQL supervisor, schema migrations and process-table APIs are specific to SQL.
The S3 queue dashboard hides arguments, exception text and results by default. It cannot inspect SQL process tables.

### Cold queue workers

For automatic refresh, configure `worker(index_interval=60)` on a queue or
pass `work --index-interval 60` to one continuous worker. Refresh runs on a
separate thread, immediately and then after each interval in seconds.
After bulk loading, run `queue.refresh_claim_index()` or the S3 CLI command
`refresh-index` once. This explicit scan writes one replaceable object per named
queue with priority floors for up to 65,536 active nonzero pages. New workers
read it once at five active pages (including the base). They still LIST pages,
but skip bodies whose current ETag matches and whose best possible priority
cannot beat an earlier job. Scheduled and leased jobs contribute to the floor.
Missing entries and changed pages take the normal path. Claims still require
a conditional page write. Refresh after substantial churn to restore coverage.

### Spread workers across queue pages

Use `queue.worker(shard=1, shards=4)` or `work --shard 1 --shards 4` on
the second of four pods. Use the zero-based pod ordinal. Worker heartbeats
show the preference. A worker prefers pages with that remainder modulo four
among jobs of equal priority. Higher priority wins across the whole queue.
This relaxes FIFO across pages. The default retains global ID tie-breaking.
An idle shard steals work, so rolling deployments need no ownership transfer.
A page CAS and lease still decide every claim. This distributes contention
on deep backlogs. It leaves enqueue ordering and LIST costs unchanged.
