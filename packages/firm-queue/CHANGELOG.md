# Changelog — firm-queue

All notable changes to `firm-queue` are documented here.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.3.0] - 2026-12-30

- Skip blocked jobs before writing leases and account for due retries in ready counts and clear.

- Reconcile abandoned S3 waiters and reserve slots for manual retries. SQL retries
  without a known concurrency policy leave the failed job intact.

- Discover S3 queues by name and wildcard, compare priorities across queues,
  refresh claim indexes and support finished-job retention and job filters.
- Reserve immediate S3 jobs at enqueue, promote waiting jobs as slots open,
  and release reservations on failed staging. Discards no longer stop a drain.
- Reacquire SQL concurrency slots on retry and transfer capacity on clear.

## [1.2.0] - 2026-12-21

### Added

- Expose bounded latest-page status for S3 queue dashboards.
- Retry explicit S3 throttling of completed job argument cleanup without replaying handlers.
- Prefer a configurable S3 page shard within each job priority and steal from idle peers.
- Publish optional ETag-bound page priority floors for faster cold S3 claims.
- S3 CLI workers stop polling on SIGTERM and drain in-flight jobs.
- Queue admission uses the shared S3 limit with the existing publisher status API.

- Alpha `S3Queue` with renewable claims, scheduled jobs, retries, atomic batches, recurring jobs, concurrency groups, optional results and argument cleanup.
- `queries.jobs_by_state(conn, "failed")` rows carry `error`, the recorded traceback text, so a
  list can show why each job failed without one `job_detail` call per row.
- Filtered job reads in `firm.queue.queries`: `filtered_jobs`, `count_jobs` and `job_ids` narrow
  a state's jobs by queue, job class, a case-insensitive search on the class and, for failed
  jobs, the exception class named in the traceback (`exception_matches`, a portable substring
  test; a chained traceback also matches its earlier exceptions). `job_ids` walks matches by id
  for bulk actions. `job_groups` counts a state's jobs per queue or class, and
  `failed_exceptions` lists the exception classes of recent failures, with exact counts up to
  its `sample` of 200 failures and `None` past it (`exception_line` and `exception_name` read one
  traceback). `job_ids(failed_upto=newest_failure(conn))` leaves out what fails later. `jobs_by_state` now delegates to `filtered_jobs`.
- `maintenance.discard_job(..., only_failed=True)` refuses a job that is not failed any more.
- `queries.jobs_per_hour(conn, now, hours=24)`: jobs finished and failed in each of the last
  hours, as range counts over `jobs.finished_at` and `failed_executions.created_at`.

### Fixed

- Coordinate competing S3 enqueue and claim calls locally and back off after sequence conflicts.
- Recheck shutdown after waiting to claim and allow error hooks to claim the next job.

- SQL workers wait for async jobs to complete before acknowledging them. Malformed job
  arguments and async exceptions now follow the job failure and retry policy.

## [1.1.0] - 2026-12-03

### Added

- `firm.queue.queries`: the read-query layer the dashboard used to keep to itself, now a supported
  surface for your own dashboards, exporters, and health checks — `state_counts`, `queue_rows`,
  `jobs_by_state`, `job_detail`, `processes`, `recurring`, and `STATES`, plus the single-queue
  reads `queue_names`, `queue_size`, and `queue_latency` (which `queues.all_queues`/`size`/
  `latency` now delegate to). Each takes a SQLAlchemy `Connection` and returns plain dicts. A
  negative `limit`/`offset` or an unknown `state` now raises `ValueError` instead of a bare
  `KeyError` or a backend-specific result. `queue_rows` runs two queries however many queues
  there are, and `job_detail` one.

### Changed

- The `fastapi` extra now requires `fastapi>=0.141.1`, keeping the integration on the current
  supported FastAPI line.

- `firm-core` pin widened from `~=1.0.0` to `~=1.0`, so this package no longer blocks a future
  `firm-core` minor. Ships with the next release of this package. See
  `docs/testing-and-contributing.md` § Cross-package pins.

- The Flask extension now resolves its database URL from `FIRM_QUEUE_DATABASE_URL` before
  `FIRM_DATABASE_URL`, looking in `app.config` before the environment, and the FastAPI lifespan
  falls back to `FIRM_DATABASE_URL` as well. One shared setting still configures every module,
  and a single module can now override it — the shape `firm-ui` already had.

  **Check this if you set `app.config["FIRM_QUEUE_DATABASE_URL"]`.** 1.0.0 ignored that key
  entirely, so if you set it *and* something else that did resolve (`app.config`'s
  `FIRM_DATABASE_URL`, or `FIRM_QUEUE_DATABASE_URL` in the environment), your queue has been
  running against the other one. It now resolves to the `app.config` queue key — probably what
  you meant when you set it, but it does move a running queue to a different database, and jobs
  already in the old one stay there. The extension raises a `RuntimeWarning` naming both URLs
  when it sees that disagreement, so this cannot pass silently; the same URL under both keys is
  not a conflict and stays quiet. Apps that set only `FIRM_DATABASE_URL`, only the environment,
  or `database_url=` are unaffected.

  Apps setting *neither* key anywhere used to raise `RuntimeError` at startup and now start if
  `FIRM_DATABASE_URL` is in the environment — the shared setting `firm-ui` already reads.

- Documented that recurring cron schedules are evaluated in UTC, not in the application's
  local time zone.

### Deprecated

Everything below shipped in 1.0.0, keeps working, warns, and is removed in 2.0. All of it is the
same correction: the framework integrations configure **the queue**, not the suite, so nothing
they own should be named as if it spoke for firm as a whole. `firm.contrib` in particular squats
the name a genuinely suite-wide integration would want, and the other modules grow their own
`contrib` as integrations land for them.

- The integrations moved from `firm.contrib.*` to **`firm.queue.contrib.*`**, so that each
  module's integrations sit under that module's own path. The old modules re-export the same
  objects, so `is` and `isinstance` still hold across both spellings.

- The Flask extension class is renamed `Firm` → **`FirmQueue`**. Reading `Firm` off
  `firm.queue.contrib.flask` warns and hands back the very same class — not a subclass — so an
  `isinstance` check in a half-migrated codebase keeps holding.

  ```python
  from firm.contrib.flask import Firm  # deprecated path and name
  from firm.queue.contrib.flask import FirmQueue  # use this
  ```

- `app.extensions["firm"]` is now **`app.extensions["firm_queue"]`**; both keys are set, and they
  point at the same extension instance.

- The Flask CLI group `flask firm` is now **`flask firm-queue`**. Both are registered; the old one
  raises a `DeprecationWarning` and prints a rename notice on stderr before running.

`app.extensions["firm"]` is the one deprecation that cannot warn — it is a plain dict key, and
reading it runs no code of ours. Grep for it rather than relying on warnings.

### Fixed

- Crash recovery now works in every deployment shape, not just under `ForkSupervisor`. A
  hard-killed process (SIGKILL, OOM) leaves its registry row behind with a stale heartbeat,
  which shielded its in-flight claims from the absent-row recovery sweep — in thread mode
  (`--mode thread`, or the embedded FastAPI/Flask adapters) and under standalone
  `firm-queue work`/`drain`, those jobs sat in `firm_queue_claimed_executions` forever.
  `ThreadSupervisor` and `firm-queue work` now prune stale-heartbeat processes and recover
  their claims at startup and periodically (a new `ReaperLoop`); `firm-queue drain` prunes and
  recovers at startup; both supervisors also reap at startup so a restart after a crash
  recovers immediately instead of waiting out `alive_threshold`.
- A `ThreadSupervisor` whose own registry row is pruned while it is still alive (its heartbeats
  stalled past `alive_threshold`, e.g. through a long database outage) now restarts its
  components under a fresh registration and reports the eviction through `on_thread_error`. It
  used to keep claiming jobs under the pruned row, so any other process's startup recovery sweep
  re-readied them while they were still running.
- Recurring tasks now honor their job's concurrency controls. A scheduled job with
  `@job(concurrency={...})` is routed through the same semaphore acquire/block logic as a normal
  enqueue, stamping `jobs.concurrency_key` and landing in `blocked_executions` when the key is
  full — previously it was pushed straight to `ready_executions` and ran unbounded. With
  `on_conflict="discard"`, a period whose key is full is skipped and the next one fires as usual.
- `discard_job` no longer leaks a concurrency slot when a dispatcher promotes the same scheduled
  job concurrently. The job row is now locked `FOR UPDATE` before reading its state, so discard
  serializes against the promotion and forfeits the slot deterministically (on SQLite,
  `BEGIN IMMEDIATE` already serializes writers). A discard that meets a worker mid-claim still
  refuses (returns `False`) without waiting on it.
- `Scheduler.sync_tasks` now upserts: a changed `schedule`/`class_name`/`queue_name`/`priority`
  for an existing task key updates the stored `recurring_tasks` row instead of leaving it stale.
- `retry_all_failed` now processes failed jobs in batches (one transaction per chunk) instead of
  one transaction per job, so "Retry all" over a large backlog no longer fans out into thousands
  of serial commits. A call still retries each job at most once, even one that fails again
  while the call is running.

## [1.0.0] - 2026-07-23

First stable release: the PyPI classifier moves to **Production/Stable** and the
inter-package pins to `~=1.0.0`.

### Changed

- **Breaking:** every firm-queue table is renamed to the workspace `firm_<module>_<entity>`
  convention — `firm_jobs` → `firm_queue_jobs`, `firm_ready_executions` →
  `firm_queue_ready_executions`, `firm_claimed_executions` → `firm_queue_claimed_executions`,
  `firm_scheduled_executions` → `firm_queue_scheduled_executions`, `firm_blocked_executions` →
  `firm_queue_blocked_executions`, `firm_failed_executions` → `firm_queue_failed_executions`,
  `firm_recurring_executions` → `firm_queue_recurring_executions`, `firm_recurring_tasks` →
  `firm_queue_recurring_tasks`, `firm_pauses` → `firm_queue_pauses`, `firm_semaphores` →
  `firm_queue_semaphores`, and the shared `firm_processes` table → `firm_queue_processes`. Every
  secondary index is renamed to match (`index_firm_jobs_*` → `index_firm_queue_jobs_*`, etc.).
  Migration `0002` renames the tables and indexes in place (existing rows preserved). Direct-SQL
  consumers, least-privilege `GRANT` recipes, and anything referencing these table or index names
  must be updated. A database migrated from 0.1.0 keeps its original Postgres sequence names
  (e.g. `firm_jobs_id_seq`).

## [0.1.0] - 2026-07-07

### Added

- Initial release: database-backed background jobs, a pure-Python port of Rails'
  [Solid Queue](https://github.com/rails/solid_queue) running on SQLite, PostgreSQL, or
  MySQL/MariaDB.
- Concurrency controls, recurring tasks, retries with configurable backoff, queue pause/resume,
  and job retention.
- Forked and threaded supervisor with heartbeats and crash recovery, plus a `firm-queue` CLI.

[Unreleased]: https://github.com/h11t-labs/firm/compare/v1.3.0...HEAD
[1.2.0]: https://github.com/h11t-labs/firm/compare/firm-queue-v1.1.0...v1.3.0
[1.1.0]: https://github.com/h11t-labs/firm/releases/tag/firm-queue-v1.1.0
[1.0.0]: https://github.com/h11t-labs/firm/compare/firm-queue-v0.1.0...firm-queue-v1.0.0
[0.1.0]: https://github.com/h11t-labs/firm/releases/tag/firm-queue-v0.1.0
