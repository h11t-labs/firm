# Changelog — firm-ui

All notable changes to `firm-ui` are documented here.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.3.0] - 2026-12-30

- Require compatible queue, cache and channel versions for dashboard actions and S3 views.

- Load SQL job policies with `--import` and report skipped manual retries.

- Add S3 job details, bulk actions, queue and cache filters, and per-topic
  history. Sensitive job diagnostics and raw cache names require opt-in.

## [1.2.0] - 2026-12-21

### Added

- Show S3 worker shard preferences alongside heartbeats.
- Install `firm-ui[s3]` for S3 queue, cache, channel, audit and archive views. The S3 tab supports failed job retry and discard, cache cleanup and channel trimming.
- Show local publisher limits and rejections on all primary S3 event and data views.

- Several audit logs on one dashboard. `build_dashboard(audit_logs={name: url | engine |
  AuditLog})`, or `--audit-log NAME=URL` / `--audit-s3-log NAME=LOG_ID` on the command line, adds
  named logs beside the default SQL and S3 logs. Each gets its own overview, event list and detail
  pages under `/audit/log/NAME`, and the Audit tab gets a picker with one pill per log (named
  ones tagged with their storage) plus the archive. A log URL without an audit table is an error.
  `Dashboard.audit_sources()` lists the logs.
  Integrity alarms of every log show above the picker on all audit pages, whichever log is open;
  a log that cannot be read is reported there too.
- A dashboard overview at `/` when more than one part is on, with an Overview tab in the header:
  one *Needs attention* list across all parts (each item tagged with its part), a block per part
  in that part's own form (queue state bar, cache space by prefix, channel messages per hour, a
  row per audit log with its verdict), and a *System* section: firm, Python and SQLAlchemy
  versions, the databases and S3 buckets in use, each part's schema against its migrations, the
  sign-in and whether the audit key is set. `DashboardApp(started_at=…)` sets the start time it
  shows. A part or log that cannot be read becomes an attention line instead of an error page.
- Use **Show archived** (on by default) to include archived events and keep Filter and Reset together on narrow screens.
- Show an archive icon and detail status for SQL and S3 events with a confirmed archive copy.
- Filter SQL and S3 audit events by related object and open timelines from event details.
- An `AuditLog` configured with `S3Storage` is shown on the same audit page as SQL (`/audit/s3`): cards, filters,
  sorting, pagination, the integrity strip and per-row status, under a source strip naming the
  bucket, prefix and stream. Routes share dashboard authentication, themes, and mount prefixes.
- A read-only archive view lists the archive's batches (status, event count, time range, signed
  rows) and opens each as a verified batch with each event's recorded signature. Pages of 25
  show their number and First / Prev / Next; Prev reaches ten pages back, and there is no total
  because an archive lists forward only.
- SQL and S3 audit logs can be shown side by side: the audit tab gets a Database / S3 / Archive
  switcher (`/audit`, `/audit/s3`, `/audit/archive`) when more than one view is configured.
  `--audit-archive-prefix` defaults to `firm-audit`, matching `ObjectStore`.

### Changed

- Every audit log with a warning, an error or no verify run yet is listed under *Needs attention*
  and above the log picker, not only one whose verify or sealer stopped.
- Retry and discard on a job row return to the filtered list they were pressed on.

- An audit log's integrity verdict looks the same on its event list as on its overview, and a
  warning, an error and a log never verified use the tampered banner's design in amber.
- Auto-refresh is one setting for the whole dashboard (cookie `firm_refresh`, 10 seconds by
  default) instead of one per part; the refresh form no longer sends a `part` field. The old
  per-part cookies are ignored. The failed jobs list waits with refreshing while a row is ticked
  or a filter menu is open, so a selection is not lost.
- The queue overview moves from `/` to `/queue` (with one part on, `/` still shows it). It no
  longer carries the audit integrity banner: an audit log that needs attention is listed on the
  dashboard overview and keeps its banner on its own audit pages. Pause and resume now return to
  `/queue`.
- The queue tab is redesigned. The overview opens with **Needs attention** — failed jobs, paused
  queues and processes that stopped reporting, each with its action — and shows the open jobs as
  one proportional bar instead of a row of counters. Queues show how long their oldest job has
  waited and whether they run; recurring schedules lead with the plain-language description.
- Job lists show the job class first and, for failed jobs, the exception and message in the row.
  The error line needs a `firm-queue` release whose `jobs_by_state` returns `error`; with an older
  one the row simply shows no error.
  Long class and queue names are cut with an ellipsis instead of pushing the actions off-screen.
- Job lists get a filter bar: a search on the job class, menus for queue, class and (failed
  jobs) error with the count each choice leaves (errors go uncounted past 200 failures), the active filters as removable chips and
  "N of M jobs · Clear filters". `?queue=` keeps working; the new parameters are `class`,
  `error` and `q`. Failed jobs get a checkbox per row and **Retry selected** / **Discard
  selected**; with a filter active, **Retry all N matching** and **Discard all N matching**
  act on every match that had failed when the page was drawn (all through `firm.queue`'s one-job retry and discard, no JavaScript
  needed). The queue overview charts finished and failed jobs per hour over the last 24 hours.
  The job detail page shows the exception name and message, with the traceback folded away.
  Needs a `firm-queue` release with `filtered_jobs`, `count_jobs`, `job_ids`, `job_groups`,
  `failed_exceptions` and `jobs_per_hour`.
- The cache tab is redesigned. It opens with one sentence (entries, estimated size, average,
  oldest entry) and **Where the space goes**: the cache split by key prefix, read from the 1,000
  largest entries and labelled as such when the cache holds more. Entries are one line each with
  long keys cut, sortable by size or age from the column headers, 25 per page by default.
  These views need a `firm-cache` release with `cache_entries` and `cache_oldest_created_at`.
- The cache entries have a filter bar: search keys, and Prefix, Size and Created menus of plain
  links, with the active filters as removable chips and "N of M entries · Clear filters". Each
  prefix under **Where the space goes** links to its entries. Sorting, paging and page size keep
  the filters. A size filter is exact (an index range); search, prefix and age filters read the
  same 1,000 largest entries as the space bar and say "searched the 1,000 largest entries" when
  the cache holds more. Needs a `firm-cache` release with `cache_count`, `cache_scan` and the
  `min_byte_size`/`max_byte_size` arguments of `cache_entries`.
- The channels tab is redesigned. It opens with one sentence, messages per hour over the last
  24 hours and the five busiest channels (with a link to all of them). Messages are a table
  with long channel names and payloads cut; a channel name filters the list to that channel.
  The trim button names the retention it applies. Needs a `firm-channel` release with
  `channel_messages`, `channel_message_count`, `channel_hourly` and `channel_last_message_at`.
- The channels message list has a filter bar like the audit events page: a payload search, a
  **Channel** facet (the busiest channels, or an exact name) and a **Sent** facet (last hour,
  6 hours, 24 hours), with each active filter as a removable chip and "N of M messages · Clear
  filters" beside them. Each hour of the 24-hour chart links to that hour's messages. The pager
  counts the filtered set and keeps the page size and the busiest-channels page. The payload
  search reads only the newest 1,000 messages matching the other filters and says so under the
  bar. Needs a `firm-channel` release with `channel_filter_messages`, `channel_filter_count` and
  `channel_search`.
- The audit tab is redesigned and now opens on an **overview** per log (`/audit/overview`,
  `/audit/s3/overview`): one sentence, the integrity verdict, how many events are sealed,
  signed or unsigned (SQL logs), events per day over the last week, the most recorded actions
  and the newest events. `/audit` and `/audit/s3` stay the event list, so existing links keep
  working. Needs a `firm-audit` release with `audit_daily`, `audit_actions` and
  `audit_seal_counts`.
- The audit event list reads as a journal: time, actor, action, subject with a preview of the
  data, and the trace id, under one heading per (UTC) day when in time order. The filter fields
  sit behind one **Filter** button; active filters show as removable chips beside the match
  count. The ID column is gone (the id sits under the time) and with it the sort-by-id header;
  `?sort=id` still works.
- The archive view has its own title and uses the shared pager look (First / Previous / Next).
- The audit overview leads with the integrity verdict at heading size: shield and state, the
  facts of the last verify run on one line, and one sentence saying what the verdict covers, for
  every state; a tamper finding still shows its full alert. The protection bar no longer repeats
  the unsealed count. An archived SQL log gets an **Archive** row (events with an archived copy,
  the rest, batches in progress; left out when it would need too many content checks, and on S3
  logs, where it would list every event object). Each day column links to that day's events.
- The audit event list filters by time (last hour, 24 hours, 7 days, or one UTC day via
  `?period=YYYY-MM-DD`; anything else is a 400). Action is a menu of the log's actions (free text
  past 200); the `Type:id` fields stay free text. The day headings read "Today" and "Yesterday"
  beside the date. An event with `changes` shows them under its subject (`field old → new`, cut
  short) instead of the data preview. Needs a `firm-audit` release whose `audit_count` /
  `audit_search` take `since`/`until` and with `audit_archive_counts`.
- The audit event page has a title bar, a flat list of facts (subject, actor, action and trace
  link to the events they share), changes as a before/after table, data and context as
  collapsible JSON, and the related objects as links.
- The archive batch list names the storage each batch came from, and says when batches on the
  page are pending or unreadable.
- One pager everywhere: range, page numbers and Previous / Next. On job lists it also holds the
  rows-per-page choice.
- Flatter styling: tables sit on the page without boxes, buttons are outlined, destructive
  actions are marked by colour instead of a fill, and the primary button is neutral.
- The header wraps on narrow screens so the refresh and theme controls stay reachable, and job
  lists become stacked blocks with 44px actions below 640px.
- The queue sub-navigation starts with **Overview**; the title carries a tag naming the storage
  backend.
- Pages declare `lang="en"`, wrap their content in `<main>`, and tables on the queue tab use
  `<thead>` with scoped headers.

### Fixed

- Read named SQL `AuditLog` instances through their configured engine.
- Scope S3 overview alerts to checked data, wrap mobile controls and return to GET pages after totals.
- A failed job shows the exception it ended with, not a later line of a multi-line message
  (PostgreSQL's `DETAIL: ...`).
- `--audit-log` without a name no longer prints the value, which may hold a database password.
- A job or event id of thousands of digits is a 404 instead of a 500, and a `return` path with
  control characters is ignored.

## [1.1.0] - 2026-12-03

### Added

- The dashboard can be **mounted inside a host application** — on its domain, in its routing,
  behind its own permissions — instead of running as a second process. One adapter per framework,
  each behind its own extra: `firm.ui.contrib.django.dashboard_urls` (`firm-ui[django]`),
  `firm.ui.contrib.flask.blueprint` (`firm-ui[flask]`), and `firm.ui.contrib.fastapi.router`
  (`firm-ui[fastapi]`). Links, form actions, and the preference cookies all carry the mount
  prefix. A mount must state who authenticates it — `authenticator=` (firm-ui checks) or
  `host_auth=True` (the host application does); neither raises `ValueError`, so mounting can never
  silently mean "no auth at all".
- `firm.ui.DashboardApp` — the dashboard with no transport attached: `handle(UIRequest) ->
  UIResponse`, the seam the adapters and the stdlib server both sit on. With `firm.ui.UIRequest`,
  `firm.ui.UIResponse`, and `firm.ui.Headers`, that is all a mount for another framework needs.
- `static_url=` points the stylesheet link at your own static pipeline, and `firm.ui.static_dir()`
  says where the file lives so you can publish it there.

### Changed

- Requires the releases that ship the read-query layers it now uses: `firm-queue~=1.1`,
  `firm-cache~=1.2`, `firm-channel~=1.1` and `firm-audit~=1.1`.

- The `fastapi` extra now requires `fastapi>=0.141.1`, keeping the dashboard adapter on the
  current supported FastAPI line.

- Request framing is now unambiguous or refused: a `Content-Length` that is not a plain number
  (including two conflicting header lines), a request framed by both `Content-Length` and
  `Transfer-Encoding`, and — on the standalone server, which frames by `Content-Length` alone — any
  chunked request are all answered `400`. Each was a body the layer in front could read differently
  than this one.
- The same-origin guard now knows the scheme the dashboard was reached over: served over HTTPS, it
  accepts an HTTPS origin only, so a page on plain HTTP at the same host can no longer post to it.
  A deployment that terminates TLS in a proxy and reports `http` to the application still accepts
  the browser's HTTPS origin.
- The dashboard's read queries moved into the packages that own the data (`firm.queue.queries`,
  `firm.cache.queries`, `firm.channel.queries`, `firm.audit.queries`), where they are now a
  supported API. firm-ui builds on them like any other consumer and keeps only presentation:
  styling, pagination glue, auth, and decoding binary columns for display. The four private
  `firm.ui.*_queries` modules are gone; import from the owning package instead.
- A configured database that cannot be reached or inspected now raises
  `DashboardConnectionError` (a clean CLI error, password masked) instead of silently starting
  the dashboard without that part's tab — a bad password or unreachable host no longer reads as
  "not configured". A reachable database without firm tables still just disables the part.

## [1.0.1] - 2026-07-28

### Changed

- Module pins widened from `~=1.0.0` to `~=1.0`. The old form (`==1.0.*`) meant this package and a
  module's next minor could not be installed together at all; the dashboard now works with any
  1.x module. No behaviour change — the floor is deliberately left where it is, since the dashboard
  needs nothing that shipped in those minors. See `docs/testing-and-contributing.md`
  § Cross-package pins.

## [1.0.0] - 2026-07-23

First stable release: the PyPI classifier moves to **Production/Stable** and the
inter-package pins to `~=1.0.0`.

### Added

- Audit **integrity panel** and per-row integrity status in the audit table, backed by the
  firm-audit verifier's canonical status row. Hardened against spoofed, oversized, or
  deeply-nested status input, and honest about rows a truncated verify run could not vouch for.

## [0.1.0] - 2026-07-07

### Added

- Initial release: optional web dashboard for firm — watch and operate the queue, cache,
  channel (pub/sub), and audit log in one place. Standard-library HTTP server with Jinja2
  templates.
- Authentication chokepoint with Basic auth, proxy-header, and custom authenticators, plus a
  safe-bind guard for non-loopback interfaces.
- Light / dark / system theme toggle.

[Unreleased]: https://github.com/h11t-labs/firm/compare/v1.3.0...HEAD
[1.2.0]: https://github.com/h11t-labs/firm/compare/firm-ui-v1.1.0...v1.3.0
[1.1.0]: https://github.com/h11t-labs/firm/releases/tag/firm-ui-v1.1.0
[1.0.0]: https://github.com/h11t-labs/firm/compare/firm-ui-v0.1.0...firm-ui-v1.0.0
[0.1.0]: https://github.com/h11t-labs/firm/releases/tag/firm-ui-v0.1.0
