# S3 storage and archives

> **Alpha** applies to `S3Storage` as the primary event store. Its API and object layout
> may change. Archiving a SQL log to S3 is independent of this status.
>
> Firm emits a `RuntimeWarning` when the process first opens a primary S3 backend
> in any environment. Imports and archive-only use do not trigger it.

`AuditLog` owns event preparation, signing, sealing, verification, retention and background
loops. Select its persistence with `storage=SqlStorage(...)` or `storage=S3Storage(...)`;
the same audit implementation runs above either adapter. SQL remains the default, so existing
`AuditLog(database_url)` and `AuditLog(engine=...)` calls keep working. S3 needs an existing
bucket, without an audit database or persistent volume. The
[tamper-evidence](tamper-evidence.md) page applies to either storage. Archival is a separate,
optional capability for either.

```python
from firm.audit import AuditLog, SqlStorage, S3Storage

sql = AuditLog(storage=SqlStorage(database_url="sqlite:///audit.db"))
s3 = AuditLog(
    storage=S3Storage(
        "my-audit-bucket",
        log_id="00000000-0000-0000-0000-000000000001",
    )
)
# The application uses the same methods and integrity options with either storage.
sql.close()
s3.close()
```

Configure bucket, endpoint, log UUID and lease settings on `S3Storage`; configure keys, grace,
sealing, verification, retention and outbox relay settings on `AuditLog`. The log closes its
adapter on exit, including any owned engine, SDK client or worker pool. An explicitly injected
SQLAlchemy engine or SDK client stays caller-owned. Configure `create_schema` on `SqlStorage`
when supplying it explicitly. The earlier `firm.audit.s3.S3AuditLog(...)` constructor remains a
compatibility shorthand for this composition; it contains no separate audit algorithms.

Install `pip install "firm-audit[s3]"` (or `"firm-stack[s3]"`). Default SQL imports do not
load boto3. The SDK uses its normal credential chain, including workload identity; do not embed
credentials in application code. Configure the bucket yourself: opening the log does not create
buckets, configure versioning or Object Lock, or change lifecycle rules.

## What S3 changes

Three things differ from SQL, and each is a deliberate consequence of having no database:

- **Writers publish the id and search fields together.** A conditional page update makes
  the event visible. Concurrent writers retry against the winning page. A late writer
  gets a later id even if it prepared its event earlier. Readers need only GET and LIST.
- **Maintenance runs under one lease.** Sealing, retention and verification take an exclusive
  lease object (compare-and-swap with a time-to-live) instead of SQL transactions and row locks.
  Recording never needs it. A sealer or pruner that finds the lease busy skips that round;
  verification waits for it.
- **`record(conn=...)` uses an outbox.** S3 cannot join your SQL transaction. With `conn`, the
  event is staged in a `firm_audit_s3_outbox` table in *your* database inside your transaction
  and published afterwards: committed means it will appear, rolled back means it never does.

Choose a stable log UUID per logical log and share it across replicas; prefixes isolate
environments.

## Recording and history

```python
from firm.audit import AuditLog, S3Storage

log = AuditLog(
    storage=S3Storage(
        "my-audit-bucket",
        log_id="00000000-0000-0000-0000-000000000001",
        prefix="production/audit",
        region="eu-west-1",
    )
)
log.record("invoice.paid", subject=("Invoice", 42), actor=("User", 7), data={"amount": 12})
events = log.history(subject=("Invoice", 42))
event = log.get(events[0]["id"])
log.close()
```

`history()` takes the same filters as `AuditLog.history()` (subject/actor in either form,
action, correlation id, `since`, `limit`) and returns the same dicts, highest id first.
`since` uses the recorded timestamp, including for delayed outbox
events. `get(receipt)` checks the stored digest. See [request costs](#storage-layout-and-costs)
before choosing this backend for large searchable histories.

### Sharing the search index between pods

Every writer maintains the index. A new pod can query it immediately. Each page holds
up to 256 ids with plaintext timestamps, actions, actor and subject identities,
correlation ids and reference pairs. Protect these pages like the events. Hashed
lookup keys reveal repeated values and can be guessed for low-cardinality identifiers.

Use `firm-audit s3 --bucket events --log-id LOG_UUID refresh-index` or
`storage.refresh_index()` for repair. This takes the maintenance lease, reads active
event bodies, recreates missing lookup keys and repairs projections. When an ETag changed it checks
the canonical event against its original ticket digest and rejects changed values.
It returns the number of pages rewritten. It cannot reconstruct missing id assignments.
A concurrent append can win a page update during repair. Repeat repair if necessary.

### Durable retries

With S3 storage, `record()` returns a receipt. SQL keeps its existing `None` return value. For a
write that must survive a crash or a timeout, prepare the event once, keep its body in your
request state, and write it — again and again if needed, from any process. Every write of the
same body lands on the same event and id.

```python
from dataclasses import asdict
import json
from firm.audit import AuditLog, S3Storage, PreparedEvent, UnknownEventOutcome

log = AuditLog(storage=S3Storage("my-audit-bucket", log_id="00000000-0000-0000-0000-000000000001"))
prepared = log.prepare("invoice.paid", subject=("Invoice", 42))
retry_token = json.dumps(asdict(prepared))
try:
    receipt = log.write(prepared)
except UnknownEventOutcome as exc:
    retry_token = json.dumps(asdict(exc.prepared))
prepared_again = PreparedEvent(**json.loads(retry_token))
log.close()
```

The body must keep the exact bytes `prepare()` produced; a reformatted body is rejected. The
event's identity, signature and timestamp are fixed at prepare time. If a timeout follows
a successful PUT, the client can reconcile it by reading the same bytes. An ambiguous
outcome raises `UnknownEventOutcome` carrying the prepared event. Permission and configuration
errors surface directly. Retry with the same bytes even after a pod restart. A committed
entry keeps its coordinate and digest after pruning. Replaying it returns the original
receipt without restoring the event. An interrupted write can leave an unpublished body
until you retry it. Keep the token durably until the write succeeds.

### Explicit grouped writes

Prepare the input once and persist the exact prepared bytes upstream for replay.
Pass a sequence of 1–256 distinct prepared events to `log.write_many(events)`.
The combined encoded input must fit the archive batch byte limit (16 MiB less 64 KiB).
Receipts follow input order. The existing per-event bodies, markers and tickets remain
authoritative for their respective purposes. A group that fits a fresh range can share
one conditional page update. Retries, contention and groups crossing a partially filled
page can fall back to individual writes. **A group is not an atomic transaction.**

On `UnknownBatchOutcome`, retry the full `exception.events` with the original identities.
Even a later validation conflict during individual fallback can leave earlier entries
committed. Do not prepare replacement events after an uncertain response. Unlike an
outbox this API cannot join a business transaction. Normal `record()` calls are unchanged.
The S3 dashboard counts grouped, fallback, active and failed batch calls on its own
adapter. Each other process has independent counters.

### Recording inside your transaction

```python
from sqlalchemy import create_engine
from firm.audit import AuditLog, S3Storage
from firm.audit.storage.s3.outbox import create_outbox

engine = create_engine("sqlite:///app.db")
create_outbox(engine)
log = AuditLog(storage=S3Storage("my-audit-bucket", log_id="00000000-0000-0000-0000-000000000001"))
with engine.begin() as conn:
    log.record("order.created", subject=("Order", 1), conn=conn)
published = log.flush_outbox(engine)
log.close()
```

`flush_outbox(engine)` publishes staged events oldest first and deletes each outbox row after
its write; pass `outbox_engine=engine` to the constructor to run that relay in the background
(`outbox_interval`, default 5 s). Publication is at least once and idempotent, so concurrent
relays are safe. Each row is bound to the endpoint, bucket, prefix and log UUID. Configure
writers and relays with the same destination. Endpoint identity ignores host case,
default HTTP(S) ports and a trailing slash. Host aliases and path case remain distinct.
Pending signed prune recovery uses the same endpoint identity. Use migration `0006` or
`create_outbox(engine)` for a standalone table. Rows without a destination remain unpublished.
Use `pending(engine, stream, destination=storage.outbox_destination)` to count one target.
S3 rejects prepared bodies above 16 MiB minus 68 KiB before staging or writing, leaving
space for archive metadata and compression overhead. The relay keeps invalid
rows for repair, progresses past them and reports their ids. `firm-audit s3 ... flush-outbox --database-url ...` does the same from a cron.

## Tamper-evidence, retention and verification

Everything on the [tamper-evidence](tamper-evidence.md) page works the same way on S3:
`mac_key`/`FIRM_AUDIT_KEY` signs every row, sealing writes independent range seals, the
anchor records coverage outside the storage, `verify()` reports the same findings, and
retention retires whole verified seal ranges behind a signed floor.

```python
from firm.audit import AuditLog, S3Storage

log = AuditLog(
    storage=S3Storage("my-audit-bucket", log_id="00000000-0000-0000-0000-000000000001"),
    mac_key="a-32+char-row-secret-................",
    max_age=90 * 86400,
    background_sealing=True,
    background_verification=True,
)
report = log.verify(full=True)
pruned = log.retention.run_once()
log.close()
```

The row MAC covers the same stored values as SQL. Publishing the id after the body
prevents an unfinished write from landing inside a sealed range. Verification reads the
original bodies independently of search fields. Seals bind numeric ids and row MACs.
Search fields and lookup keys are unsigned. Anyone able to modify them can affect results.
Protect the pages against deletion and unauthorized changes. Use an external anchor to
detect loss of entire sealed ranges. Deletion before sealing can go undetected.

## Storage layout and costs

Each log lives under `{prefix}/logs/v1/{log_id}/` and has its own ids, seals and retention.
The default prefix is `firm-audit`. Share the same log UUID across replicas. Archives
live under `{prefix}/archives/v1/{batch}/`. The archive format and outbox call the
log UUID `stream`. The Python API and CLI also accept `stream=`, `--stream`,
`--audit-s3-stream` and `FIRM_AUDIT_S3_STREAM` as aliases.

| Folder | Contents |
| --- | --- |
| `tickets/` | Earliest possible page and body digest per entry ULID |
| `events/` | One prepared body per entry, replaced by an empty object on pruning |
| `batches/` | Numeric coordinates, versions, ETags and exact search fields |
| `targets/` | Page markers and immutable postings bound to page ETags |
| `catalog/` | Sharded page counts, action counts and time bounds |
| `restore-gaps/` | Intervals omitted by a sparse native restore |
| `retired/` | Compact retry coordinates for evicted pages |
| `seals/` | Signed activation, range seals and floors |
| `state/` | Page hint, maintenance lease, verification status and pending prune intent |
| `archive-ledger/` | Archive policy, pending input, membership, receipts and acknowledgements |

- **Recording** normally needs six requests plus conditional PUTs for lookup keys.
  Shared markers can need existence checks. Writers retry page contention with jitter.
  The append that fills a page also publishes its compact postings and updates the
  catalog. This can take hundreds of extra PUTs for many distinct targets, so that one
  call is slower. Other writers continue on the next page. The event is already stored by
  then: a failure goes to `on_error`, readers load the page directly and the next full page
  repairs it. Every append rewrites the active page. Budget for page versions when
  versioning is on.
- **Cold reads** need two GETs for a live numeric id. Recent history typically takes one
  LIST, one page GET and one GET per result. For exact targets a reader lists candidate
  pages and checks their current ETags. Sparse postings include event ids and timestamps
  when the resulting filename fits in 255 bytes. Longer postings store the count and
  readers load the page to find the matching ids.
  The keys themselves contain this metadata. Protect bucket listings and request logs.
- **Dashboard totals** use per-page counts, distinct actions and timestamp bounds.
  The reader lists up to 1,000 page names per request, reads one catalog shard per
  4,096 pages and loads the unindexed tail. It skips unrelated pages and stops a
  time-ordered query when no remaining timestamp can enter the result. A backdated
  outbox event still participates in timestamp order. Multiple filters, deep offsets,
  non-time sorts, overlapping time ranges and oversized summaries may require all
  candidate pages. The directory grows with pages and action cardinality.
- **Visibility** follows the published page. Readers trust closed-page summaries while
  their page ETag matches. External deletion or mutation of a body can leave search
  counts stale until repaired. Verification reads the original objects. Use it for
  integrity checks. Search projections, postings and totals are unsigned.
- **Sealing** reads authenticated checkpoints on the newest seal and floor and the
  activation record, including after a pod restart. Idle checks inspect the tail.
  First activation, verification and signed pruning can still scan the entire stream.
  Full seal scans fetch in batches and no longer truncate the newest records.
  Verification and retention also check the checkpoint on each seal record. An invalid one
  is tampering: retention refuses before it removes anything and `verify` names the record.
- **Retention** checks minimum timestamps before fetching unsigned candidates and
  confirms expiry on each body. Signed pruning requires a verified range. Recovery
  authenticates the floor and a destination-bound intent before writing. Retention
  redacts projections and replaces bodies with empty objects to fence delayed retries.
  An interrupted unsigned prune leaves each nonempty event readable and eligible
  for archival until its body is fenced. Retention rechecks expiry, sealing and archive
  eligibility before removing any remaining bodies. Index repair can finalize empty
  fences. It cannot authorize removal of live payloads.
  Fully retired pages leave empty keys to block delayed page creation. LIST still
  covers one key per 256 lifetime ids, skipping empty pages without GET. Tickets,
  empty objects and compact retry coordinates remain. Their storage grows with lifetime
  writes. Do not automatically expire current keys. Configure lifecycle rules for
  noncurrent versions according to your recovery needs. They may retain personal data.

Run `FIRM_AUDIT_SCALE=1 uv run pytest -s tests/audit/test_s3_scale.py` for the
million-event regression. It bulk-loads local event bytes and page metadata, retaining
only the target prefixes used by the queries. It measures SDK call counts, GET bytes
and Python allocations with a fresh adapter per operation. Measure provider latency,
writer throughput and total process memory separately.

Run `FIRM_AUDIT_SCALE=1 uv run pytest -s tests/audit/test_s3_lifecycle_scale.py`
for a second million-event workload. It expires 512 events, archives the first 256
and verifies the pruning guard retains the other 256. It interrupts the second
manifest write, reopens the log and resumes publication alongside four writers
adding 64 events each. Fresh adapters check repeated pruning, archived ids and
all 256 concurrent writes. Each phase reports requests, GET body bytes and local
elapsed time. Writer contention makes request counts vary. Both workloads use
a local S3 test double. Restarts recreate adapters in the same process.

## Copy-only archival

Use a separate bucket or prefix, with its own permissions and retention. Archives contain
bounded compressed JSON Lines batches plus version-aware completion manifests, checksums,
counts, source identities, event time bounds, original timestamps, tagged payloads, and each
row's signature.

Publication freezes input first, writes data next, verifies it, and publishes the manifest last.
Readers accept only complete manifests. Interrupted publication can resume using the same
batch ID. Staged input is retained for recovery and counts toward storage cost; it can contain
uncompressed payloads. Copy-only export retains the source events.

```python
from uuid import uuid4
from firm.audit import AuditLog
from firm.audit.archive import Archive
from firm.audit.object_store import ObjectStore

archive = Archive(ObjectStore("my-archive-bucket", prefix="production/audit-cold"))
with AuditLog("sqlite:///audit.db") as audit:
    receipt = archive.export_sql(
        audit, stream="00000000-0000-0000-0000-000000000001",
        batch_id=str(uuid4()), limit=100,
    )
entries = archive.read(receipt)  # also verifies every referenced object
archive.close()
```

`export_sql` and `export_s3(source, batch_id=..., limit=100, since=None, until=None,
continuation=None)` copy a bounded selection by id, in the same entry shape (id plus a
fingerprint of the exact row, and its signature). They are not full backups.
`archive.inspect(receipt)["scope"]` exposes `continuation` and `traversal_exhausted`; pass the
continuation with a new batch ID to copy the next selection. Id traversal can miss a
late-committing lower id behind its cursor, so pause pruning when a complete historical snapshot
is required. Reusing a batch ID resumes its frozen selection and rejects a changed query; an
empty selection raises `ValueError`.

Each batch holds 1–1,000 events and up to 16 MiB decompressed. Overlapping exports may contain
identical events; `archive.read_many(receipts, max_events=10000)` and the restores deduplicate
by identity and reject conflicts.

### Reading, restoring, and protecting archives

`archive.resume(batch_id)` resumes durable staged input. `archive.read(receipt_or_manifest_key)`
verifies an archive; a receipt pins the manifest version. Missing or corrupt data fails visibly,
and cold storage that needs a provider restore raises `ObjectUnavailable`.

`archive.batches(limit=25, continuation=None)` returns one page of batches as
`(summaries, continuation)`: batch ID, manifest key, status (`complete`, `pending` for staged
input without a manifest, or `unreadable`), event count, event time range, and how many events
carry a row signature (`signed`, with `sources`). Manifests record that summary and `read()`
rejects one that disagrees with its data. It costs one LIST plus one manifest GET per batch and
verifies nothing; pages follow batch-ID order, not creation order.

`archive.read_all()` reads the whole archive out: it iterates every complete batch, verifies
each as `read()` does, and yields every event once (overlapping batches must agree, as in
`read_many()`). Pending batches are skipped and a damaged one raises. Events come in batch
order, not time order, and reading removes nothing: archives are immutable, so expire them with
a bucket lifecycle rule. To move an archive elsewhere, stream it out:

```python
import json

from firm.audit.archive import Archive
from firm.audit.object_store import ObjectStore

archive = Archive(ObjectStore("my-archive-bucket"))
with open("audit-archive.jsonl", "w", encoding="utf-8") as out:
    for entry in archive.read_all():
        out.write(json.dumps(entry, default=str) + "\n")
archive.close()
```

```python
from firm.audit import AuditLog
from firm.audit.archive import Archive
from firm.audit.object_store import ObjectStore
from firm.audit.storage.sql.archive import restore_sql

archive = Archive(ObjectStore("my-archive-bucket"))
with AuditLog("sqlite:///isolated-restored.db") as target:
    # Only use an isolated empty target, with no concurrent writers.
    restored_count = restore_sql(archive, ["firm-audit/archives/v1/BATCH_UUID/manifest.json"], target)
archive.close()
```

Start both restores with an isolated, empty target. Restore verifies and sorts batches
in private temporary files. Allow space for roughly twice the uncompressed input and
protect temporary storage like the archive. The files are disposable. SQL applies a
single transaction. S3 persists a checkpoint every 256 entries. After interruption
rerun the same input with the same keys, without concurrent writes or maintenance.
The restore path accepts more than 100 batches and 10,000 events. The separate
`read_many()` in-memory helper keeps its limits.

`restore_sql` into SQL and `archive.restore_s3(receipts,
target_s3_log)` into S3 keep original ids, timestamps and row signatures when the archive comes
from the same kind of storage (and, for S3, the same stream), so rows still verify under the
original key. A cross-source or cross-stream restore into S3 gets fresh ids, uses the target's
configured row key when signing is enabled, and retains the source identity as provenance.
A restore from S3 into SQL currently gets fresh SQL ids and preserves provenance but does **not**
re-sign the imported rows; configuring a key on the SQL target does not change this restore path.
Read provenance through `log.import_provenance(id)`, on either storage.
Seals, floors, verify status and anchors belong to the original log and are not archived; keep
a separate backup when that evidence must be recoverable.

Object Lock, versioning, legal holds, encryption, and lifecycle rules are deployment policies.
Protect manifests as well as data. Batch together only events with compatible hold and deletion
requirements. Lifecycle expiry is asynchronous; do not treat it as an exact TTL or a substitute
for verified archival. Same-account copies are not independent backups.

## Archive-before-prune

`Archiver` continuously archives an `AuditLog` with either storage and makes retention wait until
each expired row sits in a verified archive batch. (`SQLArchiver` is the same class.) The
archiver itself never deletes events and archives all unreserved events, including recent ones;
`max_age` controls the separate retention step. Each `run_once` freezes the largest prefix of the requested batch
that fits in 16 MiB minus 64 KiB. A single larger SQL entry stops discovery with its id
before reservation. Keep SQL events within this budget when using the archive guard.

```python
from firm.audit.archive import Archive
from firm.audit.object_store import ObjectStore
from firm.audit import AuditLog, S3Storage
from firm.audit.archive import Archiver

with AuditLog(
    storage=S3Storage("my-audit-bucket", log_id="00000000-0000-0000-0000-000000000001"),
    max_age=30 * 86400,
) as log:
    archive = Archive(ObjectStore("my-archive-bucket"))
    worker = Archiver(log, archive)
    worker.enable()
    receipt = worker.run_once(batch_size=100)
    status = worker.status()
    pruned_count = log.retention.run_once()
    archive.close()
```

One `run_once()` does the following:

1. Under the source's transaction or S3 lease, resume a pending batch or select up to
   `batch_size` unreserved events (default 100, maximum 1,000). Freeze their exact payloads,
   identities and row signatures. On S3, a single pending object holds the complete input
   before any membership keys are written. A restart recreates any missing keys.
2. Release that source scope and publish `input.json`, then `data.jsonl.gz`, then
   `manifest.json` under one batch UUID. Verify stored payload hashes before completing the
   manifest. Retrying a batch uses the same frozen input and conditional object writes.
3. Read the completed batch back and compare it with the reserved input. Only then acknowledge
   the batch in the source's ledger. A crash before acknowledgement leaves a pending batch
   that a later run resumes. S3 persists the verified receipt before creating the acknowledgement
   marker and removing the pending object. Recovery can replay both steps from the receipt.
4. A separate retention run checks age, exact content fingerprints and acknowledged membership.
   With signing enabled it also applies the usual seal verification and floor rules.

Schedule `run_once()` yourself, for example with a Kubernetes CronJob or a worker loop. It
returns `None` when there is no work. There is no automatic background archiver on `AuditLog`:
`background_retention` starts only pruning, and `background_sealing` starts only sealing.
The CLI commands `archive run-sql` and `archive run-s3` each process one batch per invocation;
size the schedule or drain loop to exceed the event arrival rate. Pass `--status` to request
a full source scan. Otherwise the command returns a null status. `status()` reports current
source events, unarchived events and pending batches.

Archival verification here means checksums, envelope structure and comparison with the source
batch. It preserves row MACs but does **not** authenticate them with signing keys. Use the audit
verifier on a restored log to validate row MACs, with the required original keys. Seals and
anchors are not part of an event archive.

The pruning guard consults the source ledger; it does not download every archived batch again
before deletion. Protect and retain acknowledged archive objects separately: deleting an archive
later does not revoke its recorded acknowledgement.

For a SQL log pass `stream=`, and upgrade to audit migration `0004` first (auto-create includes
it). **Upgrade every pruning process and pause pruning during activation and backfill.**
`enable()` permanently binds the log to one stream and destination. Copies made with
`export_sql`/`export_s3` do not satisfy the policy: the archiver keeps its own membership
ledger (SQL tables, or objects under `archive-ledger/` on S3). Discovery selects every
unreserved row, so late-committing lower ids are included. Delivery is at least once with
idempotent publication. After each run `log.retention.last_blocked_unarchived` reports how many expired
rows the guard kept, and above 1,000 retention routes an "archiver looks stalled" alert through
`on_error`. With sealing active, one unarchived row holds back its whole seal range.

## CLI and dashboard

`firm-audit s3` has the SQL commands' S3 counterparts, plus the write and outbox commands:

```bash
firm-audit s3 --bucket events --log-id LOG_UUID stats
firm-audit s3 --bucket events --log-id LOG_UUID refresh-index
firm-audit s3 --bucket events --log-id LOG_UUID history --subject-type Invoice --limit 20
firm-audit s3 --bucket events --log-id LOG_UUID seal
firm-audit s3 --bucket events --log-id LOG_UUID verify --full
firm-audit s3 --bucket events --log-id LOG_UUID prune
firm-audit s3 --bucket events --log-id LOG_UUID prepare invoice.paid --event-file retry.json
firm-audit s3 --bucket events --log-id LOG_UUID write retry.json
firm-audit s3 --bucket events --log-id LOG_UUID get 42
firm-audit s3 --bucket events --log-id LOG_UUID flush-outbox --database-url sqlite:///app.db
```

Archive commands:

```bash
firm-audit archive --bucket cold export-sql --database-url sqlite:///audit.db --stream STREAM_UUID --batch-id BATCH_UUID
firm-audit archive --bucket cold export-s3 --source-bucket events --log-id LOG_UUID --batch-id BATCH_UUID
firm-audit archive --bucket cold run-sql --database-url sqlite:///audit.db --stream STREAM_UUID --enable-prune-guard
firm-audit archive --bucket cold run-s3 --source-bucket events --log-id LOG_UUID --enable-prune-guard
firm-audit archive --bucket cold list                      # every batch, one JSON line each
firm-audit archive --bucket cold dump -o archive.jsonl      # every event once, verified; the
                                                            # file is replaced only on success
firm-audit archive --bucket cold read MANIFEST_KEY
firm-audit archive --bucket cold inspect MANIFEST_KEY
firm-audit archive --bucket cold restore-sql MANIFEST_KEY --target-url sqlite:///isolated.db
firm-audit archive --bucket cold restore-s3 MANIFEST_KEY --target-bucket restored --log-id LOG_UUID
```

Store group flags precede the subcommand: `--bucket`, `--prefix`, `--region`, `--endpoint-url`.
`run-sql`/`run-s3` export one batch; schedule them to drain a backlog.

For the dashboard, `firm-ui --audit-s3-bucket events --audit-s3-log-id LOG_UUID` (with
optional `--audit-s3-prefix`, `--audit-s3-region`, `--audit-s3-endpoint`) shows the S3 log on
the same audit page as SQL — cards, filters, sorting, pagination, integrity strip and per-row
status — at `/audit/s3`, under a source strip naming the bucket, prefix and log UUID.
**Show archived** is checked by default. Clear it to hide events in acknowledged
archive batches. Reset shows all active events again. The filter applies before pagination and combines with the
other search fields. Pruned events are only available in the separate archive view.
Both storage adapters check the current event fingerprint against acknowledged
membership before counting and paginating filtered results. With no acknowledgements,
the filter uses ordinary counts and pagination. With acknowledgements, S3 lists
object tags and checks page fingerprints against the ledger. Changed tags or missing
projections can require body reads. Large archived histories can still make filtering
expensive. Ordinary searches check only displayed rows for archive icons.

SQL migration `0007` adds a search index without copying event payloads. Run the
online upgrade to backfill existing members in groups of 400. SQLite triggers
invalidate index entries when events or import provenance change. PostgreSQL and
MySQL compare source digests in the database. Only changed or unindexed candidates
need Python fingerprint checks. Earlier schemas retain the full comparison for
acknowledged candidates. Retention always checks the original content independently.

An archive icon beside an event and **Archived** on its detail page mean that the
source recorded a verified archive batch matching the event content. This works
independently of signing on both SQL and S3. One-off exports and pending batches
do not qualify. The dashboard reads the source ledger without checking whether
the archive still exists. S3 uses one LIST per group of nearby ids and a HEAD for
each distinct matching batch. Retention removes events from the active list later.

`--audit-archive-bucket cold` adds the archive view at `/audit/archive`: pages of 25 batches
(pending and unreadable ones flagged, signed rows per batch); click one to see its verified
events with their recorded signatures. An archive lists forward only, so the pager shows the
page number without a total; Prev steps back up to ten pages and First returns to the start.
Both prefixes default to `firm-audit`, the same as `ObjectStore`; `--audit-s3-endpoint` also
serves the archive bucket. Each flag has an environment variable (`FIRM_AUDIT_S3_BUCKET`,
`FIRM_AUDIT_S3_LOG_ID`, `FIRM_AUDIT_S3_PREFIX`, `FIRM_AUDIT_S3_ENDPOINT`, `AWS_REGION`,
`FIRM_AUDIT_ARCHIVE_BUCKET`, `FIRM_AUDIT_ARCHIVE_PREFIX`). A SQL and an S3 log can be shown
together: with more than one of Database, S3 and Archive configured, the audit tab gets a
switcher. `build_dashboard(audit_s3=log, audit_archive=archive)` does the same
programmatically, alongside any SQL URLs.

## Kubernetes and provider validation

Replicas need SDK credentials, the bucket/stream/prefix configuration, and `FIRM_AUDIT_KEY` from
a secret store when rows are signed. Use workload identity and prefix-scoped permissions:
give readers LIST and GET, including version reads for versioned receipts. Writers need
GET and conditional PUT for tickets, events, pages, catalog, lookup markers and `state/head.json`.
Allow LIST for missing-key detection. Retention needs conditional PUT on pages, catalog, retired coordinates, markers and events.
Maintenance needs write access to its state and seals. Grant DELETE for retention and for
completing pending prune intents, and allow archivers to manage their ledger including
pending-object cleanup. Archive destinations need PUT, GET and LIST. Persist retry tokens in
application request state, never only on the pod filesystem.

The provider must support lexicographic LIST with `StartAfter`, conditional creation
(`If-None-Match: *`) and compare-and-swap (`If-Match`) on PutObject, conditional DeleteObject (`If-Match`), and S3-compatible error
codes. Directory buckets (Express One Zone) are not supported. See AWS's
[conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)
and [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)
documentation for these capabilities; verify any other endpoint by testing, not by its URL.
CI runs the live tests against RustFS.

Opt-in tests use `FIRM_TEST_S3_BUCKET` and optionally `FIRM_TEST_S3_ENDPOINT`, SDK credentials,
and `FIRM_TEST_PG_URL`/`FIRM_TEST_MYSQL_URL` (setup in
[testing and contributing](../testing-and-contributing.md)). They isolate and clean their own
prefix in the supplied **test** bucket. Workload latency and cost, rollout behaviour, and
production IAM and Object Lock policies need deployment-specific validation.

### Grouped upload concurrency

For a fresh group fitting one v1 page, `write_many` pins retry tickets, then
uploads and checks independent event objects through the adapter's worker pool.
Each phase waits for at most 16 outstanding tasks per group at a time. A single
conditional page write publishes the ordered references. Each body remains
individually prunable. Parallelism overlaps latency and does not reduce the
per-event request count. Retry an uncertain outcome with the original prepared
events. Staging alone does not make an event visible.
