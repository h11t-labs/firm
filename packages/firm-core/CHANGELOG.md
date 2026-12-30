# Changelog — firm-core

All notable changes to `firm-core` are documented here.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.3.0] - 2026-12-30

- Support batch sequence allocation and digest prefix scans.

- Verify current S3 versions and delete markers on both endpoints during
  rejoin checks. Support conditional reads of unchanged objects.

## [1.2.0] - 2026-12-21

### Fixed

- Reduce conditional write conflicts when threads update the same S3 key.

- Report unknown parallel migration stamps even alongside the expected head.

### Added

- Expose per-key S3 delete errors to adapters.
- S3 reads can reuse supplied bytes after a conditional GET returns 304.
- Pollers accept a non-blocking stop request.
- Check versioned S3 prefixes against a quiescent survivor before returning a node to service.
- Shared per-instance S3 publisher admission and rejection counters.

- Conditional S3 document updates with bounded retries for mutable state.

- `schema_setup.schema_revision()` compares a package's version stamp with its bundled
  migrations: current, behind (an upgrade is due), unknown (stamped by a newer release) or
  unstamped.
- Optional `firm-core[s3]` supplies the object client, conditional writes and maintenance lease.

- A dialect-owned identity reset after isolated audit restores that preserve integer IDs;
  PostgreSQL reconciles its generated-ID sequence before recording resumes. Audit restores
  using this seam require the updated core and audit distributions to ship together.

## [1.0.1] - 2026-12-03

### Fixed

- `create_engine_for` no longer crashes on in-memory SQLite (`sqlite://`,
  `sqlite:///:memory:`, `mode=memory`): these use `SingletonThreadPool`, which rejects the
  `pool_size`/`max_overflow` kwargs we always passed. They now use `StaticPool` with
  `check_same_thread=False`, which also shares one connection so every thread sees the same
  database instead of its own empty one.
- The shared Alembic online-migration runner now disposes its engine in a `finally`, so a
  failing `run_migrations()` no longer leaks the connection pool.

## [1.0.0] - 2026-07-23

First stable release: the PyPI classifier moves to **Production/Stable** and the
inter-package pins to `~=1.0.0`.

### Added

- Coordination-locking seams for firm-audit's tamper-evidence layer: `snapshot_transaction`
  (snapshot reads, `BEGIN IMMEDIATE` write lock) and a `with_row_lock` dialect helper
  (`FOR UPDATE` on PostgreSQL/MySQL, a no-op on SQLite paired with `BEGIN IMMEDIATE`).

## [0.1.0] - 2026-07-07

### Added

- Initial release: shared internal infrastructure for the firm packages — engine/connection
  handling, per-dialect SQL seams (SQLite, PostgreSQL, MySQL/MariaDB), the interruptible
  poller, the process registry, and configuration plumbing. Not intended for direct use;
  installed automatically by the other `firm-*` packages.

[Unreleased]: https://github.com/h11t-labs/firm/compare/v1.3.0...HEAD
[1.2.0]: https://github.com/h11t-labs/firm/compare/firm-core-v1.0.1...v1.3.0
[1.0.1]: https://github.com/h11t-labs/firm/releases/tag/firm-core-v1.0.1
[1.0.0]: https://github.com/h11t-labs/firm/compare/firm-core-v0.1.0...firm-core-v1.0.0
[0.1.0]: https://github.com/h11t-labs/firm/releases/tag/firm-core-v0.1.0
