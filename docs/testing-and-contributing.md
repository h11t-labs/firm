# Testing & contributing

## Layout

A [uv workspace](https://docs.astral.sh/uv/concepts/projects/workspaces/): each module is its own
publishable package under `packages/`, all sharing one lockfile and dev environment. They install
into the single `firm` import namespace (PEP 420), so imports are always `firm.queue`, `firm.cache`,
etc. — regardless of which packages you installed.

```
firm/
├── pyproject.toml                 # virtual workspace root: members, dev tools, lint/type config
├── packages/
│   ├── firm-core/    src/firm/_core/    # shared: engine, dialects, poller, clock, config, process
│   ├── firm-queue/   src/firm/queue/     # firm.queue  (jobs)   + queue/contrib/ + migrations/
│   ├── firm-cache/   src/firm/cache/     # firm.cache  (cache)  + migrations/
│   ├── firm-channel/ src/firm/channel/   # firm.channel (pub/sub) + migrations/
│   ├── firm-audit/   src/firm/audit/     # firm.audit  (audit log) + migrations/
│   ├── firm-ui/      src/firm/ui/        # firm.ui     (dashboard; depends on all four)
│   └── firm/                             # meta-package (no code; installs the four modules)
├── tests/{queue,cache,channel,audit,ui,contrib}/
└── docs/
```

Each module depends only on `firm-core`; `firm-ui` depends on all four; the `firm` meta-package pins
them together. See [Split into a uv workspace](https://github.com/h11t-labs/firm) for the rationale.

## Setup

```bash
uv sync    # venv + all workspace packages (editable) + all dev tools/drivers
```

## The gate

```bash
uv run pytest                                    # tests
uv run ruff check && uv run ruff format --check  # lint + format
uv run ty check packages scripts examples        # types
```

All must pass. The codebase is fully type-annotated (checked with Astral's `ty`) and formatted
with `ruff`.

## Running against Postgres and MySQL

By default the suite runs on SQLite. Point it at live databases and every database-touching test
*also* runs against them (fresh schema per test):

```bash
# spin up servers (any Docker works)
docker run -d --name bb_pg    -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=bb -p 5433:5432 postgres:15
docker run -d --name bb_mysql -e MARIADB_ROOT_PASSWORD=pw -e MARIADB_DATABASE=bb -p 3307:3306 mariadb:11

export FIRM_TEST_PG_URL="postgresql+psycopg://postgres:pw@localhost:5433/bb"
export FIRM_TEST_MYSQL_URL="mysql+pymysql://root:pw@localhost:3307/bb"

uv run pytest -p no:cacheprovider     # sqlite + postgres + mysql
```

Test ids are suffixed with the backend (`...[postgres]`, `...[mysql]`); run one backend with
`-k postgres`.

Notes:

- **Fork-mode** tests (the forking supervisor) are SQLite-only — the fork model is independent of the
  SQL backend, so it's exercised once.
- **Offline dialect-compile** tests (`test_dialect_compile.py`) assert the DDL and `SKIP LOCKED` SQL
  render correctly for Postgres/MySQL with no live database.

## Shared functional contracts

The same 94 cases exercise SQLite and MemoryS3 by default. Set
`FIRM_TEST_PG_URL`, `FIRM_TEST_MYSQL_URL` or `FIRM_TEST_S3_BUCKET` to add
PostgreSQL, MySQL or an S3 provider. Use isolated test databases only.
The fixtures recreate the tested module's tables and remove versions under a
unique test prefix. Follow the RustFS setup below before using a live bucket.

| Area | Shared cases | Coverage |
|---|---:|---|
| Cache | 28 | Reads, writes, misses, counters, multi-key operations, eviction and encryption |
| Channels | 14 | Delivery, ordering, subscription boundaries, binary messages and trim limits |
| Audit | 43 | History, search, pagination, sorting, grouped replay, ownership, sealing, archive and pruning |
| Queue | 9 | Priority, pause, scheduling, retries, cron, groups, drain, clear and async execution |

```bash
uv run python -m pytest tests -m backend_contract
uv run python -m pytest tests -m backend_contract -k live_s3
```

The benchmark matrix runs the selected contracts on SQLite, PostgreSQL, MySQL, RustFS and MinIO before timing each backend. It uses separate disposable databases and buckets. Both live S3 providers also run a conditional-write consistency race, a process crash test and concurrent producer cycles. See [beta qualification](s3-backends.md#beta-qualification).

Select `-m backend_contract -k postgres` for the PostgreSQL suite with a configured database.
The queue fixture adapts SQL enqueue, dispatch and worker entry points to
the same test interface as S3. Assertions are shared. Migrations, SQL
transactions, ETags, page rollover and provider failures have dedicated tests.
Passing these contracts does not imply identical feature sets or costs.

## S3 scale and recovery tests

The default suite checks request budgets on 513 items per module. For the opt-in
million-item runs and interpretation see [S3 performance](s3-performance.md).
Run `uv run python -m pytest tests/test_s3_resilience.py` for concurrent publish,
sweep races, lease loss, scheduler restart, CLI and mixed dashboard regressions.

## Running against S3 (RustFS)

The S3 tests run against an in-memory fake by default. `tests/audit/test_s3_integration.py` adds
real round-trips (concurrent writes, retries, sealing, verification, export, restore, and process
recovery) and skips unless `FIRM_TEST_S3_BUCKET` is set. CI runs it against
[RustFS](https://docs.rustfs.com/en/installation/container/docker); to do the same locally:

```bash
# The same official image and readiness endpoint as CI; credentials are for this test server.
docker run -d --rm --name bb_rustfs \
  -e RUSTFS_ACCESS_KEY=firm -e RUSTFS_SECRET_KEY=firm-test-secret \
  -e RUSTFS_VOLUMES=/data -e RUSTFS_CONSOLE_ENABLE=false \
  -p 127.0.0.1:9000:9000 \
  rustfs/rustfs:1.1.0@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620
curl --fail --silent --show-error --retry 30 --retry-connrefused --retry-delay 1 \
  --max-time 2 --retry-max-time 60 http://localhost:9000/health/ready

export FIRM_TEST_S3_REQUIRED=1
export FIRM_TEST_S3_BUCKET=firm-test
export FIRM_TEST_S3_ENDPOINT=http://localhost:9000
export AWS_ACCESS_KEY_ID=firm AWS_SECRET_ACCESS_KEY=firm-test-secret AWS_REGION=us-east-1

# The library never creates buckets; enable versioning so receipts can carry version IDs.
uv run python - <<'PYTHON'
import os

import boto3

s3 = boto3.client("s3", endpoint_url=os.environ["FIRM_TEST_S3_ENDPOINT"])
bucket = os.environ["FIRM_TEST_S3_BUCKET"]
s3.create_bucket(Bucket=bucket)
s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
PYTHON

uv run pytest tests/audit/test_s3_integration.py -rs
docker stop bb_rustfs
```

Notes:

- The tests write under a random prefix and delete only their own objects and versions, but use a
  dedicated **test** bucket anyway.
- `FIRM_TEST_S3_REQUIRED=1` makes a missing bucket configuration fail instead of silently skipping
  the live tests, both locally and in CI.
- Other S3-compatible endpoints must support conditional creation (`If-None-Match: *`),
  compare-and-swap (`If-Match`), and lexicographic listing with `StartAfter`. See
  [S3 & archives](audit/s3-and-archives.md) for the full provider contract.

## Upstream test parity

firm is a port of the Rails Solid stack (`solid_queue` / `solid_cache` / `solid_cable`), but it is
its own project with its own suite — not a mirror of upstream. The porting rule is simple: **every
upstream test case is handled as one of firm's own behavior tests**, living beside the functionality
it exercises (a claim spec in `test_claim.py`, an eviction spec in `test_expiry.py`, and so on).
Where firm deliberately behaves differently from Rails, that divergence is written up in
[comparison-to-rails.md](comparison-to-rails.md) rather than left as a red test.

Tests ported from upstream keep a short `# upstream: <file>.rb :: <case>` comment so the lineage is
discoverable when reconciling against a newer Solid release — but they are ordinary firm tests: they
assert firm's behavior and go green.

## Conventions

- Tests are spec-style and grouped by behavior. New behavior gets a failing test first.
- Keep the public API small; internal machinery lives under `_core/`.
- Match the surrounding style — concise docstrings, explicit SQL via SQLAlchemy Core, no clever
  metaprogramming.

## Releasing

The seven public packages are versioned independently (they share the `firm.*`
namespace but carry their own versions). Publishing is fully automated through
[`.github/workflows/release.yml`](../.github/workflows/release.yml) using
[PyPI trusted publishing](https://docs.pypi.org/trusted-publishers/) — there are no PyPI tokens
to manage. The workflow checks the changelog, builds, runs the test suite, `twine check`s,
uploads, and finishes by creating a GitHub Release for the tag — the changelog section for the
released version is the entire body (no auto-generated PR list: it isn't path-aware and would
pull in unrelated packages' PRs).

The `firm` alias stays out of coordinated PyPI uploads pending the name transfer.
Install `firm-stack` instead. A coordinated GitHub release links the package changelogs.

Before tagging, run `bash scripts/check_release.sh` from the repository root with uv.
It builds distributions, upgrades the published 1.2.0 stack with selected extras,
migrates an existing SQLite audit log and checks a clean `firm-stack[all]` installation.
CI adds `--browser` to install Chromium and exercise the dashboard against the wheels
with an in-memory S3 client. CI checks version headings for all packages.

### Changelogs

Each package keeps a `packages/<name>/CHANGELOG.md` in
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) format. PRs that make a user-visible
change add a line under the affected package's `## [Unreleased]` section — a review convention,
not CI-enforced. At release time it **is** enforced: the workflow runs
`scripts/check_changelog.py` and refuses to publish a version that has no matching
`## [<version>]` section. The changelog ships in the sdist, and PyPI links it in each package's
sidebar via the `Changelog` project URL.

### Releasing one package

To release **one package** (the common case):

1. In one PR: bump `version` in `packages/<name>/pyproject.toml` and retitle the package's
   `## [Unreleased]` section to `## [<version>] - <YYYY-MM-DD>` (leave a fresh, empty
   `## [Unreleased]` above it). If other packages should pick up the new version, adjust their
   `~=` pins in the same PR.
2. Tag the merged commit `<name>-v<version>` and push the tag:

   ```bash
   git tag firm-queue-v0.2.0 && git push origin firm-queue-v0.2.0
   ```

   The workflow refuses to publish if the tag version doesn't match the package's
   `pyproject.toml`, or if the changelog has no section for it.

### Releasing everything

To release **everything at once** (e.g. a coordinated bump), tag `v<version>`. That builds all
packages and uploads whatever isn't already on PyPI — previously published files are skipped, so
the tag is safe even when some packages didn't change (their changelogs already carry the
section for their current, released version).

Versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html): breaking changes bump
the major version. Which *other* packages a release drags along is decided by the cross-package
pins below.

### Cross-package pins

Workspace packages depend on each other with `~=<major>.<minor>` — `firm-cache~=1.1` resolves to
`>=1.1, ==1.*`. The two bounds are separate decisions:

- **The upper bound (`==1.*`) is compatibility.** It stays wide so a package never blocks someone
  from upgrading a module. A narrow `~=1.1.0` (`==1.1.*`) makes `firm-ui` and the next `firm-cache`
  minor uninstallable *together* — a resolver conflict, not merely a missed upgrade.
- **The lower bound is distribution.** Raising it is how a package guarantees the capability that
  shipped in that minor. Without it, `pip install -U firm-stack` leaves the existing `firm-cache`
  in place: pip's default `--upgrade-strategy only-if-needed` moves a dependency only when the new
  release *requires* it.

So a pin-only change is versioned by which bound moved:

| Change | Bump | Why |
|---|---|---|
| Upper bound widened | patch | Nothing new is promised; the package only stops blocking. |
| Lower bound raised | minor | The package now guarantees something it didn't before. |

After a module's minor release, decide per dependent whether its users should get the new
functionality:

- `firm` and `firm-stack` exist to deliver the suite, so their extras normally raise the floor.
  Otherwise it matters whether you installed the meta-package or the modules separately, which is
  the one thing a meta-package is for.
- `firm-ui` raises its floor only when the dashboard actually needs the new module version;
  widening its ceiling is enough otherwise.
- A package that doesn't depend on the released module doesn't move at all.

Tag the module first. A dependent that has already raised its floor isn't installable until the
module it points at is on PyPI.

The root `uv.lock` plays no part in any of this: it pins the *development* environment and resolves
internal dependencies to local paths (`source = { editable = ... }`), and it ships in neither the
wheels nor the sdists. What a consumer ends up with is decided by these pins plus their own lockfile
— which is also why raising a floor is the only way to actively push a module version out, and why
that deserves the minor bump.

> **Meta-package status:** the PyPI name `firm` is held by a dormant, release-less project and a
> [PEP 541 name-transfer request](https://github.com/pypi/support/issues/11384) is pending.
> Until it's granted, the release workflow excludes the meta-package from `v*` all-package tags
> (see the `rm dist/firm-[0-9]*` line in `release.yml`), docs use the per-package install form
> (`pip install firm-queue`), and the extras form is provided by the interim
> [`firm-stack`](https://pypi.org/project/firm-stack/) meta-package (`packages/firm-stack/` —
> keep its extras/pins in lockstep with `packages/firm/`). Once the name is ours: remove that
> `rm` line, publish the meta with a `firm-v<ver>` tag, and the `firm[queue]` extras form starts
> working; `firm-stack` then stays as a compatible alias.

## Building the docs

The documentation site is built with [Zensical](https://zensical.org) (configured in
`zensical.toml` at the repo root):

```bash
uv run zensical serve     # live preview with hot reload
uv run zensical build     # render the static site to ./site
```
