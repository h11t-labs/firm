# Changelog — firm-audit

All notable changes to `firm-audit` are documented here.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.2.0] - 2026-12-21

### Added

- Stage grouped S3 audit writes concurrently before publishing the ordered page.
- Optional `S3Storage(max_publishers=...)` bounds concurrent single and grouped writes.

- `AuditLog.write_many()` accepts prepared events and can publish a group on one S3 page.
  Retry the original batch on an uncertain outcome. Individual writes can commit separately.
- `AuditLog.stats()`, `count()`, `search()` and `detail()` expose the dashboard queries on SQL and S3.

- Primary S3 storage now emits an alpha warning on first use and requires firm-core 1.2.

- Read queries for an overview of one log, in `firm.audit.queries` and (same names and shapes)
  `firm.audit.storage.s3.queries`: `audit_daily(conn, now, days=7)` counts events per UTC
  calendar day and `audit_actions(conn, limit=10)` ranks actions by count. On S3 both read the
  catalog's page summaries: `audit_daily` returns `None` when it would have to read more than
  `DAILY_PAGE_READS` pages, and `audit_actions` reports `last_event_at` as `None`.
- `firm.audit.queries.audit_seal_counts(conn, ctx)` counts events per protection class
  (`sealed`, `unsealed`, `unprotected`). The S3 counterpart always returns `None`: its index
  keeps no class per event.
- `audit_count` and `audit_search` (SQL and S3) take keyword-only `since=`/`until=`: a half-open
  range on `created_at` (aware values are converted to UTC). On S3 only the index pages that
  straddle a range edge are read; pages wholly inside count from their summaries.
- `firm.audit.queries.audit_archive_counts(conn, max_checks=500)` reports how many events have a
  copy in an acknowledged archive batch, the rest, and batches still waiting for a receipt, or
  `None` when the log is not archived. It leaves the split out (`None`) when more than
  `max_checks` events would need a content check. The S3 counterpart always returns `None`.
- Migration `0007` indexes unchanged SQL archive members for counts and pagination.
- Search and detail queries accept `include_archive=True` to check archive acknowledgements.
- S3 index filenames fit the 255-byte component limit on filesystem-backed stores.
- The v1 log layout adds ETag-bound postings and page summaries, signed recovery intents and
  sealing checkpoints, retired page compaction and resumable S3 restore. Large restores
  use temporary external sorting. Protect noncurrent versions and temporary files.
- S3 writers publish ids and exact search fields in bounded pages. Cold readers need only
  GET and LIST. Pruned entries retain retry protection. Use `firm-audit s3 refresh-index` for repair.

- Optional `references=` and `AuditLog.scope()` link SQL and S3 events to multiple objects.
  Use `history(related_to=...)` or `history --related-to Type:id` for their timelines.
  SQL deployments need migration `0003` before using links.

- `AuditLog(storage=...)` with typed `Storage` / `StorageView` contracts and `SqlStorage` /
  `S3Storage` adapters. Event preparation and signing, sealing, verification, retention and
  background loops belong to one audit log. Existing SQL construction remains supported;
  `S3AuditLog` is a compatibility constructor with no separate audit logic.
- Storage implementations live under `firm.audit.storage.sql` / `firm.audit.storage.s3`;
  shared archive policy lives under `firm.audit.archive`. Existing documented imports remain
  available through compatibility modules.
- `S3Storage` (`firm-audit[s3]`) stores events in S3 for deployments without a database or PVC.
  It supports the same `record()`,
  `history()` (every filter, exact `since`), sequential ids, row MACs, sealing, anchors,
  `verify()`, retention and background loops — the sealer, verifier and retention code is shared
  through a storage seam. Maintenance runs
  under one lease (`StorageBusy`). `prepare()`/`write()` give idempotent retries across processes
  (`UnknownEventOutcome`), and `firm-audit s3` has the SQL commands' counterparts. Objects live
  under `{prefix}/logs/v1/{log_id}/` (`tickets/`, `targets/`, `events/`, `seals/`, `state/`, `batches/`,
  `catalog/`, `retired/`, `restore-gaps/`, `archive-ledger/`), archives under `{prefix}/archives/v1/`.
- `AuditLog.prepare()` / `write()` also support SQL with idempotent insertion under the unique
  entry id; retries of changed bytes or provenance are rejected. `get()` and `import_provenance()`
  are available on the same log with either storage.
- `record(conn=...)` with S3 storage stages the event in the caller's transaction (migration
  `0005` plus destination binding in `0006`, `firm_audit_s3_outbox`) and publishes it afterwards: `flush_outbox()`, a background
  relay via `outbox_engine=`, or `firm-audit s3 flush-outbox`.
- Verified archives for SQL and S3 logs: resumable publication, deduplicated multi-batch reads,
  `export_sql`/`export_s3` by id, and isolated restores (`restore_sql`, `Archive.restore_s3`).
  Same-storage restores keep ids and row signatures; others keep the source identity as
  provenance. Event archives do not recreate seals or external anchors.
- `Archive.batches()` pages through an archive's batches with unverified manifest summaries
  (count, time range, signed rows) and flags staged-but-unpublished (`pending`) batches.
  Manifests record `signed`/`sources`, and `read()` rejects a summary that disagrees with the data.
  `Archive.read_all()` reads a whole archive out, every event once with each batch verified;
  `firm-audit archive list` and `firm-audit archive dump` do the same from the CLI (JSON lines;
  `dump -o FILE` replaces the file only after the whole archive was read).
- Migration `0004` adds an opt-in persisted archive-before-prune policy; `Archiver` (also
  `SQLArchiver`) enforces it for SQL and S3 logs (`firm-audit archive run-sql`/`run-s3`). Both plain and
  seal-aligned retention keep unarchived rows, including the pre-activation prefix. Eligibility
  is one query per batch or seal range; `Retention.last_blocked_unarchived` counts the expired
  rows a run kept for the guard, with an "archiver looks stalled" `on_error` alert past 1,000.

### Fixed

- Coordinate individual and grouped writes to the same S3 audit log instance under load.

- Keep empty split reference filters consistent across count, search and history.
- The sealer seals only a contiguous run of settled rows. A row created after the grace cutoff
  now holds back the rows above it instead of being skipped, so a late write with an old
  `created_at` (a retried prepared event, a delayed outbox relay) or a clock-skewed writer no
  longer seals over fresher lower ids and produces a permanent false `TAMPERED`.

## [1.1.0] - 2026-12-03

### Added

- `firm.audit.queries`: the read-query layer the dashboard used to keep to itself, now a supported
  surface for your own dashboards, exporters, and health checks. Paginated, sortable
  `audit_search`/`audit_count` (where `history()` is a plain filtered read), `audit_stats`,
  `audit_detail`, plus the tamper-evidence readers `verify_status_row`, `integrity_config`,
  `integrity_state`, `row_integrity_context`, and `row_status`. Search filters take the same dual
  form as `history()` — `subject=`/`actor=` or the split `*_type=`/`*_id=` halves, never both — and
  a negative `limit`/`offset` raises `ValueError`.

### Changed

- `firm-core` pin widened from `~=1.0.0` to `~=1.0`, so this package no longer blocks a future
  `firm-core` minor. Ships with the next release of this package. See
  `docs/testing-and-contributing.md` § Cross-package pins.

### Fixed

- An interrupted anchored prune no longer wedges retention and verify into a permanent false
  `TAMPERED`. Retention appends its anchor `FLOOR` line before its database commit (the anchor
  is the hard gate), so a crash or serialization rollback in between left the anchor floor
  leading the database while the rows and their covering seals were still fully present. The
  retry — or every later run — then refused on the "pruned region must be empty" check against
  the anchor floor, and verify reported the same rows as tampered, permanently. Both sides now
  recognize the state: verify reports a warning ("anchored prune was interrupted … pending
  retry") and retention resumes the prune from the database floor after re-validating that
  contiguous seals still cover the gap. Rows below the *committed* database floor, and gap rows
  whose covering seals are missing (a forged restore), still refuse and verify as tampered.

## [1.0.0] - 2026-07-23

First stable release: the PyPI classifier moves to **Production/Stable** and the
inter-package pins to `~=1.0.0`.

### Added

- Opt-in, three-layer tamper-evidence: per-row `HMAC-SHA256` MACs; independent signed id-range
  seals plus one signed activation marker and append-only retirement-floor advances; and an
  append-only external anchor. The database schema always contains the nullable evidence columns
  and side tables; without a key only the runtime behavior is inert.
- `firm-audit verify`, persisted `firm_audit_verify_status`, and the dashboard integrity panel.
  Findings are bounded and structured; row findings link to `/audit/<id>`.
- `AuditLog(on_finding=...)` emits one structured critical/warning alert per finding run. The
  default sink writes one concise stderr line; sink failures route through `on_error`.
- An optional two-key split keeps the seal/floor/activation key off ordinary writers. Sealing and
  aligned retention run on the seal-key host; a signer mismatch is a loud no-op.
- Role-scoped retired-key archives. Retired row keys validate rows only; retired seal keys validate
  Layer-2 records. Single-key rotation requires the old secret in both archives because it signed
  both roles. Verification, anchor healing, and retention consume the archives.
- Stateless partial verification: every run checks always-on invariants, the tail, newest range,
  and `ceil(range_count / verify_cycle)` date-selected old ranges. Only `--full` guarantees full
  range coverage.
- Opt-in in-process verify loop (`background_verification=True`, `verify_interval`,
  `verify_full_every`) — a tail verify on a timer plus a periodic `--full`, each firing
  `on_finding`, mirroring the seal/retention loops. Verification can also be scheduled externally
  (a `firm-queue` recurring task or cron); see the docs.
- `firm-audit anchor-compact` rotates a mutable anchor to one signed coverage/floor `CHECKPOINT`;
  verification accepts full and compacted anchors with the same monotonic-watermark semantics.
- A thin `Signer` protocol and the current `HmacSigner` centralize signing/verification without
  adding an algorithm configuration surface.

### Security (pre-release hardening of the unreleased tamper-evidence layer)

- Verification and retention share one exact range classifier. Altered, missing, surplus,
  relocated, unsigned, or otherwise invalid rows make a sealed range tampered; retention refuses
  rather than laundering the evidence.
- Unknown Layer-2 signers are tampered findings, including row-key-signed forgeries. An unknown row
  key raises `VerifyError` only when it is the sole obstacle; co-occurring tampering still returns
  `tampered` and fires `on_finding`.
- Activation uses the highest settled NULL-MAC row as its boundary, so pre-activation keyed rows
  remain sealable. Verification acquires its database snapshot with the first side-table query,
  then reads the anchor; retention uses the same ordering.
- Anchor verification is now an O(1)-memory monotonic read: mature SEAL coverage and authentic
  FLOOR maxima replace capped per-event reconciliation. Appended junk cannot evict evidence;
  malformed lines are skipped with one warning; a younger-than-grace seal cannot contradict an
  older database snapshot.
- With an anchor, its coverage watermark catches a wiped side table and its floor watermark
  remains authoritative even when the DB floor row is gone. Without an anchor, persisted
  `sealing_observed` memory detects a later side-table wipe without false-alarming a genuinely
  never-sealed growing log; total DB+status wipe remains explicitly outside no-anchor guarantees.
- Retention refuses when an old seal key is unavailable, or when a key is configured but no
  activation exists. Aligned pruning retries serialization/deadlock failures and fsyncs the FLOOR
  anchor append before the database commit. Sealing and aligned pruning serialize on the
  never-deleted activation row (`BEGIN IMMEDIATE` on SQLite, `SELECT ... FOR UPDATE` on
  PostgreSQL/MySQL), closing stale-HWM range reuse.
- Seal-key rotation no longer disables sealing: existing Layer-2 signers may resolve through the
  current or retired seal keyring; unknown and row-only signers are still refused.
- Side-table reads use bounded keyset pages; row and anchor scans are streaming; findings and
  unresolved-row identifiers are capped. Oversized attacker-written cells are bounded before MAC
  recomputation, and `MemoryError` becomes a persisted tampered result rather than escaping.
- A broken verify-status sink routes through `on_error` without masking the returned integrity
  report or its alert.
- The pruned region is probed on every run: a row at or below the signed floor is tampered.
- **Over-length signed values fail loud at `record()` time.** Under a key, a value longer than its
  column (`VARCHAR(255)` scalars, 65535-byte `TEXT` JSON payloads) would be silently truncated by a
  non-strict MySQL and make the untouched row verify `TAMPERED`; it now raises a `ValueError` before
  the insert. The key-less write path is unchanged (byte-identical to before).
- **`key_id` collisions are a hard error, not a silent identity collapse.** Two *distinct* configured
  keys sharing an 8-hex `key_id` now fail loudly (at startup for the row/seal pair, at verify for a
  colliding retired key) instead of shadowing one another; and whether a two-key split is in force is
  decided by the secret, not the `key_id`, so a collision can no longer downgrade a split to
  single-key.
- **Keyring comma contract corrected.** A comma is always an entry delimiter; a secret cannot
  contain one. The parser is fail-closed (never merges two distinct secrets), and the docstring no
  longer over-promises a rejection it cannot make for a well-formed `,label=secret` tail.
- **Mass tampering can no longer OOM verify before it alerts.** Verify capped its findings only at
  serialize time; it now bounds the in-memory findings list during accumulation (the exact counts are
  kept separately), so a million-row tamper still persists the `TAMPERED` status and fires
  `on_finding`, with an honest "+N more" overflow count.
- **Dashboard integrity status is no longer spoofable, DoS-able, or falsely green** (firm-ui). The
  panel reads the verifier's single canonical status row by its fixed id instead of the newest by
  `ran_at` (an attacker could otherwise insert a future-dated `ok` row and pin it green); the
  `affected_identifiers` JSON parsers reject oversized input and survive deeply-nested input instead
  of 500-ing every render; and on a truncated tamper run the per-row table degrades sealed rows it
  cannot vouch for to an honest "not individually verified" mark rather than a green checkmark.

### Changed

- **Breaking:** the audit table is renamed `firm_audits` → `firm_audit_events` to match the
  workspace `firm_<module>_<entity>` table convention. Migration `0002` renames the table and its
  secondary indexes in place (existing rows preserved). Direct-SQL consumers, least-privilege
  `GRANT` recipes, and any code referencing `firm.audit.schema.audits` (now
  `firm.audit.schema.audit_events`) must be updated. A database migrated from 0.1.0 keeps its
  original Postgres sequence name `firm_audits_id_seq`.

## [0.1.0] - 2026-07-07

### Added

- Initial release: database-backed, append-only audit log (original to firm — no Rails
  counterpart) running on SQLite, PostgreSQL, or MySQL/MariaDB.
- Opt-in retention, `history()` querying, and a `firm-audit` CLI.

[Unreleased]: https://github.com/h11t-labs/firm/compare/v1.3.0...HEAD
[1.2.0]: https://github.com/h11t-labs/firm/compare/firm-audit-v1.1.0...v1.3.0
[1.1.0]: https://github.com/h11t-labs/firm/releases/tag/firm-audit-v1.1.0
[1.0.0]: https://github.com/h11t-labs/firm/compare/firm-audit-v0.1.0...firm-audit-v1.0.0
[0.1.0]: https://github.com/h11t-labs/firm/releases/tag/firm-audit-v0.1.0
