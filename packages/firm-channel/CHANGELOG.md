# Changelog — firm-channel

All notable changes to `firm-channel` are documented here.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.3.0] - 2026-12-30

- Normalize ISO time bounds to UTC for S3 message pages.

- Add `broadcast_many` for ordered batches. Track subscription boundaries per
  callback, including SQL transactions that commit out of ID order.
- Revalidate quiet S3 tails and expose per-topic message metadata.

## [1.2.0] - 2026-12-21

### Fixed

- Auto-trim can reach all sealed S3 pages, including those past page 128.

### Added

- S3 listeners follow sealed pages from the subscriber cursor without listing topic history.
- Optional `S3Channel(max_publishers=...)` bounds concurrent broadcasts.

- Alpha `S3Channel` with ordered per-topic delivery and retention.
- `queries.channel_messages(conn, channel, limit, offset)` and
  `queries.channel_message_count(conn, channel)`: one channel's buffered messages and how many
  there are.
- `queries.channel_hourly(conn, now, hours=24)`: messages buffered per hour, oldest hour first.
- `queries.channel_last_message_at(conn)`: when the newest buffered message was written.
- `queries.channel_filter_messages(conn, *, channel, since, until, limit, offset)` and
  `queries.channel_filter_count(conn, *, channel, since, until)`: buffered messages narrowed to
  one channel and/or a half-open `created_at` range (served by the existing indexes).
- `queries.channel_search(conn, needle, *, channel, since, until, scan=1000, limit, offset)`:
  messages whose payload contains `needle` (exact bytes). Payloads have no substring index, so it
  reads only the newest `scan` messages that pass the other filters and reports `scanned` and
  `complete` so callers can say how far it looked.

## [1.1.0] - 2026-12-03

### Added

- `firm.channel.queries`: the read-query layer the dashboard used to keep to itself, now a
  supported surface for your own dashboards, exporters, and health checks — `channel_stats`,
  `channel_top`, and `channel_recent`, `Connection` in / dicts out. Channel names and payloads come
  back as raw `bytes`, so decoding for display is the caller's decision. A negative `limit`/`offset`
  raises `ValueError`.
- `firm-channel stats` now also reports an estimated total payload size (`SUM(length(payload))`),
  matching `firm-cache stats`'s count-plus-size output.

### Changed

- `firm-core` pin widened from `~=1.0.0` to `~=1.0`, so this package no longer blocks a future
  `firm-core` minor. Ships with the next release of this package. See
  `docs/testing-and-contributing.md` § Cross-package pins.
- `firm-channel trim` builds its one-shot `Channel` with `auto_trim=False`, so the command no
  longer spins up a background trimmer thread pool it never uses (matching `firm-cache`'s one-shot
  commands, which pass `auto_expire=False`).

### Fixed

- Channel names longer than the 1024-byte `channel` column are now truncated with a hash suffix
  (mirroring the cache's key normalization) so they stay unique and fit. Previously an over-long
  name raised a MySQL "Data too long" error or was silently truncated, while SQLite/Postgres
  accepted it — an inconsistency across backends.

## [1.0.0] - 2026-07-23

First stable release: the PyPI classifier moves to **Production/Stable** and the
inter-package pins to `~=1.0.0`.

### Changed

- **Breaking:** the messages table is renamed `firm_messages` → `firm_channel_messages` to match
  the workspace `firm_<module>_<entity>` table convention, and its secondary indexes are renamed to
  match (`index_firm_messages_*` → `index_firm_channel_messages_*`). Migration `0002` renames the
  table and its indexes in place (existing rows preserved). Direct-SQL consumers, least-privilege
  `GRANT` recipes, and anything referencing these names must be updated. A database migrated from
  0.1.0 keeps its original Postgres sequence name `firm_messages_id_seq`.

## [0.1.0] - 2026-07-07

### Added

- Initial release: database-backed publish/subscribe, a pure-Python port of Rails'
  [Solid Cable](https://github.com/rails/solid_cable) running on SQLite, PostgreSQL, or
  MySQL/MariaDB.
- Broadcast/subscribe over the database with a polling listener and automatic message trimming,
  plus a `firm-channel` CLI.

[Unreleased]: https://github.com/h11t-labs/firm/compare/v1.3.0...HEAD
[1.2.0]: https://github.com/h11t-labs/firm/compare/firm-channel-v1.1.0...v1.3.0
[1.1.0]: https://github.com/h11t-labs/firm/releases/tag/firm-channel-v1.1.0
[1.0.0]: https://github.com/h11t-labs/firm/compare/firm-channel-v0.1.0...firm-channel-v1.0.0
[0.1.0]: https://github.com/h11t-labs/firm/releases/tag/firm-channel-v0.1.0
