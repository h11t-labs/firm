# 🪨 firm

```
███████╗██╗██████╗ ███╗   ███╗
██╔════╝██║██╔══██╗████╗ ████║
█████╗  ██║██████╔╝██╔████╔██║
██╔══╝  ██║██╔══██╗██║╚██╔╝██║
██║     ██║██║  ██║██║ ╚═╝ ██║
╚═╝     ╚═╝╚═╝  ╚═╝╚═╝     ╚═╝
```

Pure-Python ports of the Rails 8 **Solid** stack — keep background jobs and caching in your existing
SQL database, no Redis required.

> Inspired by the Rails Solid stack from 37signals
> ([solid_queue](https://github.com/rails/solid_queue), [solid_cache](https://github.com/rails/solid_cache),
> [solid_cable](https://github.com/rails/solid_cable)).

**📚 Documentation: [h11t-labs.github.io/firm](https://h11t-labs.github.io/firm/)**

**One namespace, four independent modules** — install only the one you need:

| Module | Install | Ports | Highlights |
|---|---|---|---|
| **[queue](docs/queue/overview.md)** | `pip install firm-queue` | `solid_queue` — background jobs | concurrency controls, recurring tasks, retries, forked/threaded supervisor, crash recovery |
| **[cache](docs/cache/overview.md)** | `pip install firm-cache` | `solid_cache` — cache store | FIFO age/size/count eviction, JSON/msgpack/pickle values, at-rest encryption |
| **[channel](docs/channel/overview.md)** | `pip install firm-channel` | `solid_cable` — pub/sub | broadcast/subscribe over your database, polling listener, automatic message trimming |
| **[audit](docs/audit/overview.md)** | `pip install firm-audit` | *(none — original to firm)* | append-only audit log, opt-in retention, `history()` querying |

Add database drivers and features as extras — `firm-queue[postgres]`,
`firm-cache[encryption]`, … (see **[Installation](docs/installation.md)**). All four modules run
on **SQLite**, **PostgreSQL**, and **MySQL/MariaDB** — verified live against all three. The top-level
package imports nothing heavy, so a queue-only process never loads the cache, pub/sub, or audit code.
Audit also offers [S3 primary storage and archives](docs/audit/s3-and-archives.md) through
`firm-audit[s3]`, for deployments without an audit database or persistent volume.

You can also run the [S3 adapters and dashboard](docs/s3-backends.md) without a database.
**Alpha** applies to S3 primary storage for audit, queue, cache and channels.
Use low-rate pilot workloads and idempotent handlers. APIs and object layouts may change.
S3 supports scoped decorated jobs, threaded workers, bounded cache eviction, channel
trimming and explicit dashboard totals. See the [shared functional contracts](docs/testing-and-contributing.md#shared-functional-contracts)
for coverage across SQL and S3. Only SQL can participate directly in an application
database transaction. S3 operations across multiple objects have separate commit points.

### Throughput and latency

[Benchmark SQLite, PostgreSQL, MySQL, RustFS and MinIO](docs/backend-benchmarks.md)
using the same operations. A short SQLite sample with 200 signed 1 KiB writes
measured 5,868 events/s at 0.235 ms p99 with one writer on macOS arm64.
Use the [Actions reports](https://github.com/h11t-labs/firm/actions/workflows/benchmarks.yml)
for per-backend results, request counts and latency percentiles.

```bash
uv run python -m benchmarks --backend sqlite --items 200 --workers 1 4 > sqlite.jsonl
uv run python -m benchmarks.report sqlite.jsonl
```

### S3 operational checks

The primary S3 backends remain **alpha**. See [recovery and qualification](docs/s3-backends.md#beta-qualification)
for version checks on returning nodes, the 24-hour test and overload coverage.
[Worker sharding](docs/s3-backends.md#spread-workers-across-queue-pages)
spreads equal-priority jobs across pages with automatic stealing. Physical
audit segments remain an [isolated experiment](docs/backend-benchmarks.md#packed-audit-slots).

### S3 at one million items

[Reproduce the benchmarks](docs/s3-performance.md) with one million cache keys,
queued jobs, messages on one topic and audit events per fixture. First dashboard pages
took **26, 5, 3 and 37 S3 requests**, respectively. A fresh worker claiming one job
used **5 GETs with a refreshed priority index**, 7,817 without it and 4 on a
warm claim. All three also made 8 LISTs and one PUT. Building that optional
index cost 7,813 GETs, 8 LISTs and one PUT for this equal-priority workload. Full cache expiry made 2,001,000 requests. Budget for restarts and cleanup.

```bash
FIRM_S3_SCALE=1 uv run python -m pytest -s tests/test_s3_workloads.py
FIRM_AUDIT_SCALE=1 uv run python -m pytest -s tests/audit/test_s3_scale.py tests/audit/test_s3_lifecycle_scale.py
```

These offline workloads measure adapter behavior with simulated S3. Live RustFS tests
check provider semantics separately. No production throughput is implied.

## Quickstart

```python
import firm.queue as bq
bq.configure(database_url="postgresql://localhost/myapp")

@bq.job()
def greet(name): print(f"hi {name}")

greet.enqueue("Ada")        # then: firm-queue start --import myapp.jobs
```

```python
from firm.cache import Cache
cache = Cache(database_url="postgresql://localhost/myapp")
cache.fetch("k", lambda: expensive())
```

```python
from firm.channel import Channel
ps = Channel(database_url="postgresql://localhost/myapp")
ps.subscribe("room:42", lambda payload: print(payload))
ps.broadcast("room:42", b'{"msg": "hi"}')
```

```python
from firm.audit import AuditLog
audit = AuditLog(database_url="postgresql://localhost/myapp")
audit.record("invoice.paid", subject=invoice, actor=user, data={"amount": 4200})
```

## Documentation

The docs live in [`docs/`](docs/index.md) and are built with
[Zensical](https://zensical.org) (the Material for MkDocs team's successor to MkDocs);
configuration is in [`zensical.toml`](zensical.toml).

```bash
uv run zensical serve     # live preview at http://localhost:8000
uv run zensical build     # render the static site to ./site
```

Key pages: **[Cookbook](docs/cookbook.md)** (lots of examples + combinations) ·
**[API cheatsheet](docs/api.md)** · [queue overview](docs/queue/overview.md) ·
[cache overview](docs/cache/overview.md) · [channel overview](docs/channel/overview.md) ·
[audit overview](docs/audit/overview.md) ·
[framework integration](docs/contrib.md) · [dashboard](docs/ui.md) ·
[database backends](docs/database-backends.md) · [comparison to Rails](docs/comparison-to-rails.md).

Runnable [`examples/`](examples/) cover each module and combinations. For LLM/agent consumption see
[`llms.txt`](llms.txt) (curated index) and [`llms-full.txt`](llms-full.txt) (all docs in one file).

## Development

```bash
uv sync
uv run pre-commit install     # ruff + ty + llms-full regeneration run on every commit
uv run pytest                 # tests (SQLite; set FIRM_TEST_PG_URL / _MYSQL_URL for live PG/MySQL)
uv run ruff check
uv run ty check packages scripts examples
uv run pre-commit run --all-files   # run every hook manually
```

See [docs/testing-and-contributing.md](docs/testing-and-contributing.md).
