# Changelog — firm-cache

All notable changes to `firm-cache` are documented here.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.4.0] - 2026-12-30

- Require firm-core 1.3 for digest prefix scans.

- Use one expiry cutoff per multi-read and leave pending batches alone during expiry
  scans.

- S3 now publishes multi-key changes through one decision, supports large
  replacements and checks for delete/recreate races in multi-key reads.
  Upgrade all clients together or switch prefixes. Searches by stored cache
  name require explicit opt-in and expose names even with value encryption.
- Compute each distinct miss once in `fetch_multi`.

## [1.3.0] - 2026-12-21

### Fixed

- Report S3 read and decode errors once, preserving strict fetch semantics.
- Counter updates acquire an exclusive lock during initialization to avoid a MySQL lock upgrade deadlock under concurrent increments.

### Added

- Optional local_cache_bytes bounds ETag-revalidated encoded S3 cache values.
- Optional `S3Cache(max_publishers=...)` bounds concurrent sets and counter mutations.

- Alpha `S3Cache` with per-key conditional writes, expiry and counters.
- `queries.cache_entries(conn, limit, offset, sort=..., descending=...)`: a page of entries newest
  or oldest first (`sort="created"`) or largest or smallest first (`sort="size"`), both
  index-backed. `queries.CACHE_SORTS` names the accepted orders.
- `queries.cache_oldest_created_at(conn)`: when the oldest entry still in the cache was written.
- `queries.cache_entries(..., min_byte_size=..., max_byte_size=...)` narrows the listing to a size
  range (the `byte_size` index serves it), and `queries.cache_count(conn, min_byte_size=...,
  max_byte_size=...)` counts it.
- `queries.cache_scan(conn, ..., prefix=..., contains=..., created_after=..., created_before=...)`
  filters on the key bytes and the write time, which no index covers, within a bounded window of
  the largest entries (`window=`, default `queries.CACHE_SCAN_WINDOW`, 1,000). It returns the page
  of matches with `matches`, `scanned` and `complete`, so a caller can say the search was partial.

## [1.2.0] - 2026-12-03

### Security

- The `msgpack` extra now requires `msgpack>=1.2.3`, which carries a security fix.

### Changed

- At-rest encryption now uses **AES-256-GCM**. Create keys with the new `firm.cache.generate_key()`
  (`"aes256gcm:<base64>"`). Fernet keys (AES-128-CBC) still work but raise a
  `DeprecationWarning`; migrate by prepending a new key (`encrypt_key=[generate_key(), old]`) —
  existing Fernet rows stay readable and new writes use AES-256-GCM.

- The `encryption` extra now requires `cryptography>=50.0.0`, incorporating the latest
  cryptography fixes and dropping older cryptography releases from the supported install set.

### Added

- `firm.cache.queries`: the read-query layer the dashboard used to keep to itself, now a supported
  surface for your own dashboards, exporters, and health checks — `cache_stats` and `cache_recent`,
  `Connection` in / dicts out. Keys come back as raw `bytes` (a cache key is arbitrary bytes), so
  decoding for display is the caller's decision. A negative `limit`/`offset` raises `ValueError`.
- `firm-cache trim` accepts `--max-age`, `--max-size`, `--max-entries`, and `--batch-size` so a
  one-shot eviction can target specific limits instead of only the process defaults.

### Fixed

- `increment` (and `decrement`, which delegates to it) now triggers auto-expiry after committing,
  matching every other write path. An increment-only workload (rate limiters, counters) previously
  grew the table unbounded because no eviction pass was ever scheduled.

## [1.1.0] - 2026-07-28

### Added

- `MsgpackCoder`: the value coder the `firm-cache[msgpack]` extra was already advertising, now
  shipped. Same value shapes as the JSON default in a compact binary form, and just as safe to
  decode (no code execution on load). `from firm.cache import MsgpackCoder`.
  Payloads carry a one-byte `0xc1` tag so that rows written by another coder read as misses
  instead of being misdecoded — without it, a JSON-written int `1` (the byte `b"1"`) is a valid
  msgpack fixint and would read back as `49`. Readers outside firm must strip that byte.

## [1.0.0] - 2026-07-23

First stable release: the PyPI classifier moves to **Production/Stable** and the
inter-package pins to `~=1.0.0`.

### Changed

- **Breaking:** the cache table is renamed `firm_entries` → `firm_cache_entries` to match the
  workspace `firm_<module>_<entity>` table convention, and its secondary indexes are renamed to
  match (`index_firm_entries_*` → `index_firm_cache_entries_*`). Migration `0002` renames the table
  and its indexes in place (existing rows preserved). Direct-SQL consumers, least-privilege `GRANT`
  recipes, and anything referencing these names must be updated. A database migrated from 0.1.0
  keeps its original Postgres sequence name `firm_entries_id_seq`.

## [0.1.0] - 2026-07-07

### Added

- Initial release: database-backed cache store, a pure-Python port of Rails'
  [Solid Cache](https://github.com/rails/solid_cache) running on SQLite, PostgreSQL, or
  MySQL/MariaDB.
- FIFO eviction by age, size, and entry count; pluggable coders; optional at-rest encryption
  (`firm-cache[encryption]`).
- `fetch` with `force`/`skip_nil`, failure-safe reads, and a `firm-cache` CLI.

[Unreleased]: https://github.com/h11t-labs/firm/compare/v1.3.0...HEAD
[1.3.0]: https://github.com/h11t-labs/firm/compare/firm-cache-v1.2.0...v1.3.0
[1.2.0]: https://github.com/h11t-labs/firm/releases/tag/firm-cache-v1.2.0
[1.0.0]: https://github.com/h11t-labs/firm/compare/firm-cache-v0.1.0...firm-cache-v1.0.0
[0.1.0]: https://github.com/h11t-labs/firm/releases/tag/firm-cache-v0.1.0
