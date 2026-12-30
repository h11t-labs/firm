# API cheatsheet

A flat, greppable reference of firm's public API — return types are shown in `# ->` comments, and
keyword-only parameters are simply listed by name. See the [Cookbook](cookbook.md) for worked,
runnable examples.

## firm.queue

```python
import firm.queue as bq
from firm.queue import current_runtime

# bq.configure(database_url, ...) -> Runtime (process-global). All but database_url are keyword-only;
# pass engine=<your SQLAlchemy engine> instead of a URL to share your app's engine/pool:
bq.configure("postgresql://localhost/app", busy_timeout_ms=5000,
             pool_size=20, max_overflow=40,
             default_queue="default", preserve_finished_jobs=True)
current_runtime()        # -> Runtime


@bq.job(queue="default", priority=0, attempts=1, backoff=3.0, concurrency=None)
def my_job(x):           # the function stays directly callable
    ...


my_job.enqueue(x)                    # -> int | None  (job id, or None if discarded)
my_job.enqueue_at(when, x)           # when: datetime
my_job.enqueue_in(delta, x)          # delta: timedelta
```

Concurrency (the `concurrency=` dict on `@bq.job`):

```python
concurrency = {
    "key": lambda *a, **k: a[0],  # the variable part of the concurrency key
    "to": 1,                      # max simultaneous executions per key
    "duration": 300,              # seconds before the semaphore expires (failsafe)
    "group": None,                # share a key namespace across jobs (default: this job)
    "on_conflict": "block",       # "block" (queue it) or "discard" (drop it)
}
```

Management (`from firm.queue import queues`), each takes a `Runtime`:

```python
from firm.queue import queues

queues.all_queues(rt)    # -> list[str]
queues.size(rt, q)       # -> int
queues.pause(rt, q)
queues.resume(rt, q)
queues.is_paused(rt, q)  # -> bool
queues.clear(rt, q)      # -> int  (jobs removed)
queues.latency(rt, q)    # -> float  (seconds since the oldest ready job)
```

Maintenance (`from firm.queue import maintenance`):

```python
from datetime import timedelta
from firm.queue import maintenance

maintenance.retry_failed(rt, job_id)                          # -> bool
maintenance.retry_all_failed(rt)                              # -> int
maintenance.clear_finished(rt, older_than=timedelta(days=7), batch_size=500)  # -> int
```

Running workers:

```python
# CLI (production):
#   firm-queue start --import myapp.jobs [--mode fork|thread] [--threads N] [--queues a,b]

from firm.queue import current_runtime
from firm.queue.supervisor import (ThreadSupervisor, ForkSupervisor, SupervisorConfig,
                                     WorkerConfig, DispatcherConfig)

config = SupervisorConfig(workers=[WorkerConfig(queues=("*",), threads=3)],
                          dispatchers=[DispatcherConfig()], recurring=[])
sup = ThreadSupervisor(current_runtime(), config)   # in-process; .start() is non-blocking
sup.start()
sup.stop()                                          # or:  with ThreadSupervisor(rt, config): ...
ForkSupervisor(current_runtime(), config).start()   # production default (POSIX); blocks
```

Single steps (no long-lived process):

```python
from firm.queue.worker import run_ready
from firm.queue.dispatcher import dispatch_once, run_maintenance

run_ready(rt, queues=("*",), limit=10)    # -> int  (claim + run one batch of up to `limit`)
dispatch_once(rt)                          # -> int  (promote due scheduled jobs)
run_maintenance(rt)                         # -> int  (release blocked jobs with capacity)
```

Recurring (`from firm.queue.scheduler import RecurringTask, Scheduler`):

```python
from firm.queue.scheduler import RecurringTask, Scheduler

# 5-field cron; pass a list as SupervisorConfig(recurring=[...]) to start a scheduler automatically
task = RecurringTask(key="nightly", schedule="0 3 * * *", job=my_job, args=(), kwargs={})
Scheduler(rt, [task]).tick()   # manual: enqueue anything due this period
```

Read queries (for custom dashboards) — each takes a live SQLAlchemy `Connection` and returns
plain dicts; this is what the `firm-ui` dashboard is built on:

```python
from firm.queue import queries

queries.STATES                                     # the valid `state` values, in display order
queries.state_counts(conn, queue=None)             # -> dict[str, int]  (per state, plus total)
queries.queue_rows(conn, now)                      # -> list[dict]  (name, size, latency, paused)
queries.queue_names(conn)                          # -> list[str]  (queues with ready jobs)
queries.queue_size(conn, queue)                    # -> int
queries.queue_latency(conn, queue, now)            # -> float  (seconds, 0.0 if empty)
queries.jobs_by_state(conn, state, limit=50, offset=0, queue=None)   # -> list[dict]; failed rows carry "error"
queries.filtered_jobs(conn, state, queue=None, class_name=None, exception=None, search=None,
                      limit=50, offset=0)          # jobs_by_state, narrowed; exception: failed only
queries.count_jobs(conn, state, queue=None, class_name=None, exception=None, search=None)  # -> int
queries.job_ids(conn, state, after=0, limit=500, among=None)  # -> list[int], ascending (same filters)
queries.job_groups(conn, state, "queue", limit=50)  # -> [{"name", "count"}]; "queue" | "class"
queries.failed_exceptions(conn, queue=None, sample=200, limit=10)  # -> [{"name", "count"}]
queries.exception_name(error)                      # -> "GatewayTimeout" | None
queries.exception_matches("GatewayTimeout")        # -> SQL predicate on the failed traceback
queries.jobs_per_hour(conn, now, hours=24)         # -> [{"finished": int, "failed": int}], oldest first
queries.job_detail(conn, job_id)                   # -> dict | None
queries.processes(conn, now, alive_threshold=300.0)  # -> list[dict]  (+ age, alive)
queries.recurring(conn)                            # -> list[dict]
# a negative limit/offset, or an unknown state, raises ValueError.
```

## firm.cache

```python
from firm.cache import Cache, JSONCoder, MsgpackCoder, PickleCoder, generate_key

# database_url is positional; everything after it is keyword-only (defaults shown):
cache = Cache("sqlite:///cache.db", engine=None, coder=None, encrypt_key=None,
              max_age=1209600.0, max_size=268435456, max_entries=None,   # 2 weeks / 256 MiB / off
              expiry_batch_size=100, max_key_bytesize=1024, size_estimate_samples=10000,
              create_schema=True, auto_expire=True, background_expiry=False, expiry_interval=60.0)

cache.get(key)                      # -> Any | None
cache.set(key, value)
cache.fetch(key, default_or_callable)   # -> Any  (compute + store on a miss)
cache.delete(key)                   # -> bool
cache.exist(key)                    # -> bool
cache.get_multi(keys)               # -> dict
cache.set_multi(mapping)
cache.increment(key, by=1)          # -> int
cache.decrement(key, by=1)          # -> int
cache.clear()
cache.close()                       # or:  with Cache(...) as cache: ...
# keys are str|bytes; values go through the coder (JSONCoder by default; MsgpackCoder for
# compact binary rows, PickleCoder for arbitrary Python objects — see cache/encryption-and-coders).
# encrypt_key=generate_key() encrypts values at rest with AES-256-GCM (needs the [encryption]
# extra); a list rotates keys. Legacy Fernet keys still decrypt but are deprecated.
```

Read queries (for custom dashboards), `Connection` in / dicts out:

```python
from firm.cache import queries

queries.cache_stats(conn)                        # -> {"entries": int, "estimated_size": int}
queries.cache_recent(conn, limit=50, offset=0)   # -> list[dict]  (id, key, byte_size, created_at)
queries.cache_entries(conn, limit=50, offset=0, sort="size", descending=True)  # same rows; sort: "created" | "size"
queries.cache_entries(conn, min_byte_size=1024, max_byte_size=10240)  # a size range (index-backed)
queries.cache_count(conn, min_byte_size=1024)    # -> int, the total for the same size range
queries.cache_scan(conn, prefix=b"views/", contains=b"products", window=1000)
# -> {"entries": [...], "matches": int, "scanned": int, "complete": bool}; also created_after=,
# created_before=, min_/max_byte_size=, sort=, descending=. The key and created_at have no index,
# so these filters read only the `window` largest entries; complete=False means more were left.
queries.cache_oldest_created_at(conn)            # -> datetime | None
# `key` is raw bytes (a cache key is arbitrary bytes — decode it yourself for display);
# a negative limit/offset raises ValueError.
```

## firm.channel

```python
from firm.channel import Channel

channel = Channel("sqlite:///cable.db", engine=None, polling_interval=0.1,
                  message_retention=86400.0, auto_trim=True, trim_batch_size=100,
                  create_schema=True)

channel.broadcast(name, payload)    # name/payload: str|bytes (str payloads are UTF-8 encoded)
channel.broadcast_many(name, [payload, b"next"])  # one topic, 1–128 messages
channel.subscribe(name, callback)   # callback(payload: bytes); only future messages; per-process
channel.unsubscribe(name, callback)
channel.trim()                      # -> int
channel.close()                     # or:  with Channel(...) as channel: ...
```

Read queries (for custom dashboards), `Connection` in / dicts out:

```python
from firm.channel import queries

queries.channel_stats(conn)                       # -> {"messages": int, "channels": int}
queries.channel_top(conn, limit=25, offset=0)     # -> list[dict]  (channel, count, last)
queries.channel_recent(conn, limit=50, offset=0)  # -> list[dict]  (id, channel, payload, created_at)
queries.channel_messages(conn, b"room:1", limit=50, offset=0)  # the same rows for one channel
queries.channel_message_count(conn, b"room:1")  # -> int
queries.channel_last_message_at(conn)             # -> datetime | None
queries.channel_hourly(conn, now, hours=24)       # -> list[int]  (messages per hour, oldest first)
# Filtered reads: an exact channel and/or a half-open sent-time range (naive UTC, since <= t < until)
queries.channel_filter_messages(conn, channel=b"room:1", since=None, until=None, limit=50, offset=0)
queries.channel_filter_count(conn, channel=None, since=None, until=None)  # -> int
# Payload substring search (exact bytes), bounded: reads only the newest `scan` filtered messages
queries.channel_search(conn, b"hello", channel=None, since=None, until=None, scan=1000)
# -> {"messages": list[dict], "matches": int, "scanned": int, "complete": bool}
# `channel` and `payload` are raw bytes (decode them yourself for display);
# a negative limit/offset raises ValueError.
```

## firm.audit

```python
from firm.audit import AuditLog, Ref, record

# database_url is positional; everything after it is keyword-only (defaults shown):
audit = AuditLog("sqlite:///audit.db", engine=None, create_schema=True,
                 max_age=None, background_retention=False, retention_interval=3600.0)

audit.record(action, subject=None, actor=None, data=None, changes=None,
             correlation_id=None, references=(), context=None, conn=None)
audit.scope(*references)  # context manager for record() and prepare()
audit.history(related_to=None, subject=None, subject_type=None, subject_id=None,
              actor=None, actor_type=None, actor_id=None, action=None,
              correlation_id=None, since=None, limit=100)   # -> list[dict]
# subject_type=/subject_id= filter independently (either alone, or both); same for actor_*.
# pass either subject= or subject_type=/subject_id= for a field, never both (raises ValueError).
# a bare-string filter (actor="cron") filters by type only.
audit.close()                       # or:  with AuditLog(...) as audit: ...

# shared-DB, same-transaction (atomic with the business change):
record(conn, action, subject=None, actor=None, data=None, changes=None,
       correlation_id=None, references=(), context=None)

# subject/actor accept the same forms — type and id are each optional:
#   invoice                     domain object with `.id`  -> (ClassName, id)
#   ("Invoice", 42)             tuple; either half may be None (empty/None id -> NULL)
#   "cron"                      bare string -> a role/kind label, stored as the type (no id)
#   Ref("User", 7, name="…")    explicit, with an optional human-readable display name
#   None                        no actor/subject (a system event)
# An object may define __firm_audit_ref__(self) -> Ref to customize its audit identity.
# Each event dict from history()/get() carries subject_label/actor_label (the display names).
# data/changes/context: dicts stored as JSON text (not native JSON/JSONB).
```

Read queries (for custom dashboards), `Connection` in / dicts out — paginated search where
`history()` is a plain filtered read, plus the tamper-evidence status:

```python
from firm.audit import queries

queries.audit_stats(conn)            # -> {"events": int, "actions": int, "last_event_at": dt|None}
queries.audit_count(conn, archived=None, related_to=None, action=None, subject=None, subject_type=None, subject_id=None,
                    actor=None, actor_type=None, actor_id=None, correlation_id=None,
                    since=None, until=None)   # -> int
queries.audit_search(conn, **same_filters, sort="created_at", dir="desc",
                     limit=25, offset=0, include_archive=False)  # history() shape + row_mac
queries.audit_detail(conn, event_id, include_archive=False)  # -> dict | None
queries.audit_daily(conn, now, days=7)    # -> [{"day": date, "count": int}], UTC days, oldest first
queries.audit_actions(conn, limit=10)     # -> [{"action", "count", "last_event_at"}], most recorded first
queries.audit_seal_counts(conn, queries.row_integrity_context(conn))
                                          # -> {"sealed", "unsealed", "unprotected"} | None (not in use)
queries.audit_archive_counts(conn, max_checks=queries.ARCHIVE_COUNT_CHECKS)
                                          # -> {"events", "archived", "unarchived", "pending_batches"} | None
# since/until keep since <= created_at < until (a range on the indexed created_at; aware
# datetimes are converted to UTC). audit_archive_counts is None when the log is not archived;
# archived/unarchived are None when more than max_checks events would need a content check.
# archived=True/False filters by confirmed archive membership before pagination.
# include_archive=True adds an archived boolean for matching, acknowledged batches.
queries.SORT_COLUMNS, queries.DEFAULT_SORT # the sortable columns and the default
# filters behave exactly as in history() (a bare string filters by type only, and passing both
# forms for one field raises ValueError); an unknown sort/dir falls back to the default, and a
# negative limit/offset raises ValueError.

# tamper-evidence (only meaningful when a key is configured; see audit/tamper-evidence):
queries.verify_status_row(conn)                       # -> dict | None  (the verifier's status row)
queries.integrity_config(conn, key_configured=True)   # -> IntegrityConfig
queries.integrity_state(status, config, now=None,
                        verify_max_age=..., anchor_max_age=...)   # -> IntegrityState (pure)
queries.row_integrity_context(conn)   # -> dict  (the per-row signals, gathered once)
queries.row_status(row, ctx)          # -> "sealed"|"unsealed"|"unprotected"|"tampered"|... | None
# IntegrityState carries state, tone (ok/warn/danger/neutral), escalate, and cause tokens.
```

## firm.queue.contrib (optional — `[flask]` / `[fastapi]` extras)

```python
# FastAPI: app = FastAPI(lifespan=lifespan(database_url=..., embed_workers=False,
#                                          queues=("*",), threads=3))
from firm.queue.contrib.fastapi import lifespan

# Flask: FirmQueue(app, database_url=None, embed_workers=False, queues=("*",), threads=3)
#   reads app.config/env FIRM_QUEUE_DATABASE_URL, then FIRM_DATABASE_URL;
#   registers `flask firm-queue worker`
from firm.queue.contrib.flask import FirmQueue

from firm.queue.contrib.sqlalchemy import enqueue_after_commit
enqueue_after_commit(session, my_job, x)   # enqueues iff the session commits
```

## firm.ui (optional — the `firm-ui` package)

```python
from firm.ui import BasicAuth, build_dashboard, serve, static_dir
dash = build_dashboard(database_url=None, queue_url=None, cache_url=None,
                       channel_url=None, audit_url=None,
                       audit_s3=None, audit_archive=None,
                       audit_logs=None)   # -> Dashboard (close() when done)
# audit_logs: {name: database URL | Engine | AuditLog}; extra logs under /audit/log/<name>
dash.audit_sources()   # -> [AuditSource(key, label, log, base)], default SQL, default S3, named
serve(dash, host="127.0.0.1", port=8787, authenticator=None, channel_trim_retention=None)

# the dashboard without a transport: handle(UIRequest) -> UIResponse
from firm.ui import DashboardApp, Headers, UIRequest, UIResponse
app = DashboardApp(dash, authenticator=None, channel_trim_retention=None, static_url=None)
app.handle(UIRequest("GET", "/jobs", query="state=failed", headers=Headers(...),
                     body=b"", peer="", prefix="/firm", host="app.example"))
static_dir()   # -> Path  (the stylesheet's directory, to serve it from your own pipeline)
```

Mounts (each behind its own extra — `[django]` / `[flask]` / `[fastapi]`). Every one needs either
`authenticator=` or `host_auth=True`; both unset raises `ValueError`:

```python
from firm.ui.contrib.django import dashboard_urls, dashboard_view   # decorator=…, host_auth=…
from firm.ui.contrib.flask import blueprint                          # -> Blueprint
from firm.ui.contrib.fastapi import router                           # -> APIRouter
```

## Command-line tools

```bash
firm-queue start|work|drain|dispatch|maintenance --database-url ... --import myapp.jobs
firm-cache stats|clear|trim --database-url ...
firm-channel stats|trim --database-url ...
firm-audit stats|history|prune --database-url ...
firm-ui --database-url ... [--queue-url ... --cache-url ... --channel-url ... --audit-url ...] [--host --port]
```

Database URLs come from `--database-url` or the `FIRM_*_DATABASE_URL` env vars. Bare
`postgresql://` / `mysql://` URLs auto-normalize to the shipped drivers (`[postgres]` / `[mysql]`).


## Optional S3 audit and archival APIs

`firm.audit` exports `AuditLog`, `SqlStorage`, `S3Storage`, `Storage`, `PreparedEvent`,
`UnknownBatchOutcome` and `UnknownEventOutcome`; archives live in `firm.audit.archive`. Importing `firm.audit` loads no boto3;
`S3Storage` and archives need `firm-audit[s3]`.

- `firm.audit.AuditLog(database_url=None, *, engine=None, storage=None, ...)` selects persistence with a `Storage` adapter. Without `storage`, the existing SQL shorthand remains supported. Keys, sealing, verification and retention options always belong to this one log; `storage` cannot be combined with `database_url` or `engine`.
- `firm.audit.SqlStorage(engine=None, *, database_url=None, create_schema=True)` stores events and integrity records in SQL tables. Configure schema creation here when passing it explicitly to `AuditLog`.
- `firm.audit.S3Storage(bucket, log_id=None, *, stream=None, prefix="firm-audit", region=None, endpoint_url=None, client=None, workers=16, lease_ttl=300.0, lease_wait=5.0)` stores the same events and integrity records in S3. Pass exactly one UUID using `log_id` or its compatibility alias `stream`. The bucket must already exist.
- `AuditLog.record(action, *, subject=None, actor=None, data=None, changes=None, correlation_id=None, references=(), context=None, conn=None) -> Receipt | None`. SQL keeps its `None` return; S3 returns a receipt for direct writes. A supplied connection joins the SQL transaction, or stages an S3 event in its outbox (`firm_audit_s3_outbox`).
- `AuditLog.prepare(action, *, subject=None, actor=None, data=None, changes=None, correlation_id=None, references=(), context=None, created_at=None, provenance=None) -> PreparedEvent`; `write(prepared) -> int | Receipt` is idempotent per body and returns the SQL id or S3 receipt. Ambiguous S3 failures raise `UnknownEventOutcome` carrying `.prepared`.
- `AuditLog.write_many(events) -> list[int | Receipt]` accepts prepared events in input order. SQL writes individually. S3 can combine publication on one page. Groups can partially commit. Retry the original `UnknownBatchOutcome.events` after ambiguous S3 failures.
- `AuditLog.stats()`, `count(**filters)`, `search(sort="created_at", dir="desc", limit=25, offset=0, include_archive=False, **filters)` and `detail(event_id, include_archive=False)` run the dashboard queries on SQL or S3. Search and count accept action, actor, subject, related references, correlation and `archived` filters. Details and search rows include integrity fields. Missing reference and correlation values sort first ascending and last descending. Equal sort keys use descending event IDs.
- `AuditLog.history(*, related_to=None, subject=None, subject_type=None, subject_id=None, actor=None, actor_type=None, actor_id=None, action=None, correlation_id=None, since=None, limit=100) -> list[dict]`; `get(id) -> dict | None`; `import_provenance(id) -> dict | None`. S3 also accepts an object key or `Receipt` in `get()`.
- `AuditLog(..., outbox_engine=None, outbox_interval=5.0, create_outbox=True)` optionally relays committed S3 events in the background; `flush_outbox(engine, *, limit=1000) -> int` runs it explicitly. SQL writes already join their caller's transaction and need no relay.
- `firm.audit.PreparedEvent(body)` with property `entry_id`; `firm.audit.storage.StorageBusy` reports a busy maintenance lease. Retry envelopes freeze timestamps, typed JSON strings and signatures before persistence.
- `AuditLog.close()` closes its adapter and any resources the adapter created. Injected engines and SDK clients stay caller-owned. Context-manager exit does the same; closing the log twice is safe.
- `firm.audit.Storage` is the typed persistence contract. Its consistent maintenance scopes implement `firm.audit.storage.StorageView`; see [internals](audit/internals.md#storage-adapters).
- `firm.audit.s3.S3AuditLog(bucket, *, stream, ...)` remains a compatibility constructor for `AuditLog(storage=S3Storage(...))`. It inherits every audit operation without overriding signing or policy.
- `firm.audit.storage.s3.outbox`: `create_outbox(bind)`, `pending(engine, stream, *, destination=None) -> int`, `flush(engine, log, *, limit=1000) -> int`.
- `firm.audit.storage.s3.queries` mirrors `firm.audit.queries` over an `AuditLog` configured with `S3Storage` (`audit_stats`, `audit_count`, `audit_search`, `audit_detail`, `audit_daily`, `audit_actions`, `verify_status_row`, `integrity_config`) for the dashboard. There `audit_daily` returns `None` when it cannot count from the page summaries, and `audit_actions` leaves `last_event_at` as `None`; `audit_seal_counts` and `audit_archive_counts` always return `None`. `since`/`until` on `audit_count`/`audit_search` read only the index pages that straddle a range edge.
- `firm.audit.object_store.Receipt(key, sha256, version_id=None)`; `ObjectStore(bucket, *, prefix="firm-audit", region=None, endpoint_url=None, client=None)`.
- `firm.audit.archive.Archive(store)`; `publish(entries, *, batch_id=None, scope=None) -> Receipt`; `resume(batch_id) -> Receipt`; `read(receipt_or_key) -> list`; `inspect(receipt_or_key) -> dict`; `read_many(receipts, *, max_events=10000) -> list`; `batches(*, limit=25, continuation=None) -> tuple[list, str | None]` (unverified summaries, batch-ID order); `read_all() -> Iterator[dict]` (every event once, each batch verified).
- `Archive.export_sql(source, *, stream, batch_id, limit=100, since=None, until=None, continuation=None) -> Receipt`; `Archive.export_s3(source, *, batch_id, limit=100, since=None, until=None, continuation=None) -> Receipt`.
- `Archive.restore_s3(receipts, target) -> int` and `firm.audit.storage.sql.archive.restore_sql(archive, receipts, target) -> int` require an empty target; native SQL archives and native S3 archives of the same stream keep ids and row signatures. Cross-source restores into S3 use its configured signing key; S3-to-SQL restores currently preserve provenance without re-signing imported rows.
- `firm.audit.archive.Archiver(log, archive, *, stream=None)` for an `AuditLog` with either storage (SQL needs `stream`; S3 uses its configured stream); `enable()` persists the pruning guard, `run_once(*, batch_size=100) -> Receipt | None`, `status() -> dict` (`events`, `unarchived`, `pending_batches`). `SQLArchiver` is the same class.

See [S3 & archives](audit/s3-and-archives.md) for guarantees, supported restore paths, and limits.

Imported SQL event provenance is available through `firm.audit.storage.sql.archive.import_provenance(conn, event_id)`. Cross-storage restores retain source identities separately from destination IDs.
