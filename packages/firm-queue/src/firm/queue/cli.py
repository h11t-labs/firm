"""Command-line entry point: ``firm-queue start|work|drain|dispatch|maintenance``.

Jobs live in the user's own modules, so commands take ``--import`` to load the modules that
register them, and a database URL via ``--database-url`` or ``FIRM_QUEUE_DATABASE_URL``.
"""

from __future__ import annotations

import importlib
import json
import os
import signal
import threading
import time

from .._core import process as process_registry
from .._core.cli import db_option, require_click, require_url, s3_group
from .._core.config import Runtime
from .._core.process import HeartbeatPoller, ProcessInfo
from . import __version__
from .config import configure
from .dispatcher import dispatch_once, run_maintenance
from .hooks import HOOKS
from .recovery import ReaperLoop, reap_dead_processes, recover_orphaned_claims
from .registry import REGISTRY
from .s3 import S3Queue
from .s3_runtime import S3Worker
from .supervisor import (
    DispatcherConfig,
    ForkSupervisor,
    SupervisorConfig,
    ThreadSupervisor,
    WorkerConfig,
)
from .worker import Worker, run_ready

click = require_click("queue")

# Match SupervisorConfig.heartbeat_interval/alive_threshold; the standalone commands have no
# supervisor config to read them from.
_HEARTBEAT_INTERVAL = 60.0
_ALIVE_THRESHOLD = 300.0


def _recover_at_startup(runtime: Runtime) -> None:
    """Prune stale-heartbeat processes and recover orphaned claims before starting work.

    Without a supervisor around, nothing else reaps: a predecessor that was hard-killed left a
    stale process row that shields its claims from the absent-row sweep forever."""
    reap_dead_processes(runtime, _ALIVE_THRESHOLD)
    recover_orphaned_claims(runtime)


def _register_worker_process(runtime: Runtime, kind_name: str) -> int:
    """Register a process row for a standalone command, so its claims carry a ``process_id``
    and a crash leaves a stale row that ``prune_dead`` + recovery can find — a NULL
    ``process_id`` claim would be stranded forever."""
    return process_registry.register(
        runtime.engine,
        ProcessInfo(
            kind="Worker",
            name=process_registry.generate_name(kind_name),
            pid=os.getpid(),
        ),
    )


_db_option = db_option("FIRM_QUEUE_DATABASE_URL")
_import_option = click.option(
    "--import",
    "imports",
    multiple=True,
    help="Module(s) to import so their @job definitions register (repeatable).",
)


def _configure(database_url: str | None, imports: tuple[str, ...]) -> Runtime:
    url = require_url(database_url, "FIRM_QUEUE_DATABASE_URL")
    for module in imports:
        importlib.import_module(module)
    return configure(database_url=url)


@click.group(help="firm-queue — database-backed background jobs.")
@click.version_option(__version__, prog_name="firm-queue")
def main() -> None:
    pass


@main.command(help="Run the full stack (workers + dispatcher).")
@_db_option
@_import_option
@click.option("--queues", default="*", show_default=True, help="Comma-separated queue patterns.")
@click.option("--threads", default=3, type=int, show_default=True)
@click.option(
    "--mode",
    type=click.Choice(["fork", "thread"]),
    default="fork",
    show_default=True,
    envvar="FIRM_QUEUE_MODE",
    help="Supervisor mode; falls back to the FIRM_QUEUE_MODE env var, then 'fork'.",
)
def start(
    database_url: str | None, imports: tuple[str, ...], queues: str, threads: int, mode: str
) -> None:
    runtime = _configure(database_url, imports)
    config = SupervisorConfig(
        workers=[WorkerConfig(queues=tuple(queues.split(",")), threads=threads)],
        dispatchers=[DispatcherConfig()],
    )
    if mode == "fork":
        ForkSupervisor(runtime, config).start()
    else:
        supervisor = ThreadSupervisor(runtime, config)
        supervisor.start()
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            supervisor.stop()


@main.command(help="Run a single worker until interrupted.")
@_db_option
@_import_option
@click.option("--queues", default="*", show_default=True)
@click.option("--threads", default=3, type=int, show_default=True)
def work(database_url: str | None, imports: tuple[str, ...], queues: str, threads: int) -> None:
    runtime = _configure(database_url, imports)
    _recover_at_startup(runtime)
    process_id = _register_worker_process(runtime, "worker")
    worker = Worker(
        runtime, queues=tuple(queues.split(",")), threads=threads, process_id=process_id
    )
    # If our process row is pruned while we're still alive, self-terminate instead of running on.
    evicted = threading.Event()
    heartbeat = HeartbeatPoller(
        runtime.engine,
        process_id,
        _HEARTBEAT_INTERVAL,
        on_error=HOOKS.fire_error,
        on_evicted=evicted.set,
    )
    # No supervisor around to reap for us: recover hard-killed peers' claims ourselves.
    reaper = ReaperLoop(runtime, _HEARTBEAT_INTERVAL, _ALIVE_THRESHOLD, on_error=HOOKS.fire_error)
    worker.start()
    heartbeat.start()
    reaper.start()
    try:
        while not evicted.is_set():
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        worker.stop()
        heartbeat.stop()
        reaper.stop()
        process_registry.deregister(runtime.engine, process_id)


@main.command(help="Drain ready jobs once and exit (no polling).")
@_db_option
@_import_option
@click.option("--queues", default="*", show_default=True)
@click.option("--limit", default=100, type=int, show_default=True)
def drain(database_url: str | None, imports: tuple[str, ...], queues: str, limit: int) -> None:
    runtime = _configure(database_url, imports)
    _recover_at_startup(runtime)  # re-readied orphans are drained like any other ready job
    process_id = _register_worker_process(runtime, "drain")
    try:
        processed = run_ready(
            runtime, queues=tuple(queues.split(",")), limit=limit, process_id=process_id
        )
    finally:
        process_registry.deregister(runtime.engine, process_id)
    click.echo(f"processed {processed} job(s)")


@main.command(help="Promote due scheduled jobs once and exit.")
@_db_option
@_import_option
def dispatch(database_url: str | None, imports: tuple[str, ...]) -> None:
    runtime = _configure(database_url, imports)
    click.echo(f"dispatched {dispatch_once(runtime)} job(s)")


@main.command(help="Run concurrency maintenance once and exit.")
@_db_option
@_import_option
def maintenance(database_url: str | None, imports: tuple[str, ...]) -> None:
    runtime = _configure(database_url, imports)
    click.echo(f"promoted {run_maintenance(runtime)} blocked job(s)")


s3 = s3_group(
    main,
    S3Queue,
    "firm-queue",
    click.option("--name", default="default"),
    click.option(
        "--diagnostics",
        is_flag=True,
        help="Record error text on workers and show sensitive fields in detail",
    ),
)


@s3.command("queues")
@click.pass_obj
def s3_queues(queue: S3Queue) -> None:
    """List persistent queue names in the selected prefix."""
    click.echo(json.dumps(queue.queue_names()))


@s3.command("register")
@click.pass_obj
def s3_register(queue: S3Queue) -> None:
    """Register a legacy queue for wildcard workers."""
    queue.register_queue()


@s3.command("workers")
@click.pass_obj
def s3_workers(queue: S3Queue) -> None:
    click.echo(json.dumps(queue.workers()))


@s3.command("refresh-index")
@click.pass_obj
def s3_refresh_index(queue: S3Queue) -> None:
    """Scan active pages and publish priority bounds for new workers."""
    click.echo(queue.refresh_claim_index())


@s3.command("jobs")
@click.option("--state", type=click.Choice(S3Queue.states))
@click.option("--cursor", default="")
@click.option("--search", default="")
@click.option("--exception", default="")
@click.option("--class-name", default="")
@click.pass_obj
def s3_jobs(
    queue: S3Queue, state: str | None, cursor: str, search: str, exception: str, class_name: str
) -> None:
    if exception and state and state != "failed":
        raise click.UsageError("--exception applies to failed jobs only")
    click.echo(
        json.dumps(
            queue.inspect_page(
                cursor,
                status=state or "",
                search=search,
                exception=exception,
                class_name=class_name,
            )
        )
    )


def _selected(
    queue: S3Queue, names: str | None, keep: bool, preserve: bool = False
) -> list[S3Queue]:
    """Borrow one SDK client for all named queues during this CLI invocation."""
    queue.keep_results = keep
    queue.preserve_finished_jobs = preserve
    if names is None:
        return [queue]
    patterns = [name.strip() for name in names.split(",")]
    if not all(patterns) or any("*" in n[:-1] for n in patterns):
        raise click.UsageError("use queue names, prefix* or *")
    available = (
        sorted({task.queue_name for task in REGISTRY.all().values()} | set(queue.queue_names()))
        if "*" in names
        else []
    )
    ordered: list[str] = []
    for pattern in patterns:
        if pattern.endswith("*"):
            matches = [n for n in available if n.startswith(pattern[:-1])]
        else:
            matches = [pattern]
        ordered.extend(n for n in matches if n not in ordered)
    if not ordered:
        raise click.UsageError("no known queues match the queue selector")
    return [
        queue
        if name == queue.name
        else S3Queue(
            queue.store.bucket,
            client=queue.store.client,
            prefix=queue.store.prefix,
            name=name,
            diagnostics=queue.diagnostics,
            keep_results=keep,
            preserve_finished_jobs=preserve,
        )
        for name in ordered
    ]


def _global(names: str | None) -> bool:
    return bool(names and any(n.strip() == "*" for n in names.split(",")))


@s3.command("detail")
@click.argument("ident", type=click.IntRange(min=1))
@click.pass_obj
def s3_detail(queue: S3Queue, ident: int) -> None:
    detail = queue.job_detail(ident)
    if detail is None:
        raise click.ClickException("Job not found")
    click.echo(json.dumps(detail))


@s3.command("clear-finished")
@click.option("--older-than", type=click.IntRange(min=0), help="Minimum age in seconds")
@click.option("--batch-size", type=click.IntRange(min=1), default=500)
@click.confirmation_option(prompt="Delete a batch of retained job results?")
@click.pass_obj
def s3_clear_finished(queue: S3Queue, older_than: int | None, batch_size: int) -> None:
    from datetime import timedelta

    age = timedelta(seconds=older_than) if older_than is not None else None
    click.echo(queue.clear_finished(age, batch_size))


@s3.command("drain")
@click.option("--queues", help="Queue names or prefix* in order, or * for global priority")
@click.option("--import", "imports", multiple=True, required=True)
@click.option("--limit", type=click.IntRange(min=0), default=100)
@click.option("--keep-results", is_flag=True)
@click.option(
    "--preserve-finished-jobs",
    is_flag=True,
    help="Keep completion metadata without storing return values",
)
@click.pass_obj
def s3_drain(
    queue: S3Queue,
    queues: str | None,
    imports: tuple[str, ...],
    limit: int,
    keep_results: bool,
    preserve_finished_jobs: bool,
) -> None:
    for module in imports:
        importlib.import_module(module)
    worker = S3Worker(
        *_selected(queue, queues, keep_results, preserve_finished_jobs),
        global_priority=_global(queues),
    )
    click.echo(f"processed {worker.drain(limit)} job(s)")


@s3.command("clear")
@click.confirmation_option(prompt="Discard ready jobs in this queue?")
@click.pass_obj
def s3_clear(queue: S3Queue) -> None:
    click.echo(queue.clear())


@s3.command("work")
@click.option(
    "--index-interval",
    type=click.IntRange(min=1),
    help="Seconds between automatic priority index refreshes",
)
@click.option(
    "--shard", type=click.IntRange(min=0), default=0, help="Zero-based preferred page shard"
)
@click.option("--shards", type=click.IntRange(min=1), default=1, help="Number of page shards")
@click.option("--queues", help="Queue names or prefix* in order, or * for global priority")
@click.option("--threads", type=click.IntRange(min=1), default=1)
@click.option("--polling-interval", type=click.FloatRange(min=0, min_open=True), default=1.0)
@click.option("--import", "imports", multiple=True, required=True)
@click.option("--once", is_flag=True)
@click.option("--keep-results", is_flag=True)
@click.option(
    "--preserve-finished-jobs",
    is_flag=True,
    help="Keep completion metadata without storing return values",
)
@click.option("--tasks", help="RecurringTask sequence in module:attribute form")
@click.option(
    "--sweep-interval", type=click.IntRange(min=1), help="Seconds between argument sweeps"
)
@click.pass_obj
def s3_work(
    queue: S3Queue,
    queues: str | None,
    imports: tuple[str, ...],
    once: bool,
    threads: int,
    polling_interval: float,
    keep_results: bool,
    preserve_finished_jobs: bool,
    tasks: str | None,
    sweep_interval: int | None,
    index_interval: int | None,
    shard: int,
    shards: int,
) -> None:
    import time

    for module in imports:
        importlib.import_module(module)
    recurring = ()
    if tasks:
        module, _, attr = tasks.partition(":")
        recurring = tuple(getattr(importlib.import_module(module), attr))
    selected = _selected(queue, queues, keep_results, preserve_finished_jobs)
    if shard >= shards:
        raise click.UsageError("--shard must be smaller than --shards")
    worker = S3Worker(
        *selected,
        global_priority=_global(queues),
        index_interval=index_interval,
        threads=threads,
        polling_interval=polling_interval,
        shard=shard,
        shards=shards,
    )
    if {t.job.queue_name for t in recurring} - {q.name for q in selected}:
        raise click.UsageError("recurring task refers to an unselected queue")

    def maintenance() -> None:
        nonlocal next_tick, next_sweep, next_discovery, selected
        now = time.monotonic()
        if queues and "*" in queues and now >= next_discovery:
            next_discovery = now + 30
            try:
                current = {q.name: q for q in selected}
                found = _selected(queue, queues, keep_results, preserve_finished_jobs)
                selected = [current.get(q.name, q) for q in found]
                worker.update_queues(*selected)
            except Exception as exc:
                queue.on_error(exc)
        tick = recurring and now >= next_tick
        sweep = sweep_interval and now >= next_sweep
        if tick:
            next_tick = now + 5
        if sweep_interval and sweep:
            next_sweep = now + sweep_interval
        for source in selected:
            try:
                if tick:
                    source.tick([t for t in recurring if t.job.queue_name == source.name])
                if sweep:
                    source.sweep_arguments(dry_run=False)
            except Exception as exc:
                if once:
                    raise
                click.echo(
                    f"S3 maintenance failed for {source.name} ({type(exc).__name__})", err=True
                )
                source.on_error(exc)

    next_tick = next_sweep = 0.0
    next_discovery = time.monotonic() + 30
    stopping = False

    def terminate(signum: int, frame: object) -> None:
        nonlocal stopping
        stopping = True
        worker.request_stop()

    main = threading.current_thread() is threading.main_thread()
    previous = signal.signal(signal.SIGTERM, terminate) if main else None
    try:
        maintenance()
        if stopping:
            return
        if once:
            worker.run_once()
            return
        worker.start()
        try:
            while not stopping:
                time.sleep(1)
                if not stopping:
                    maintenance()
        finally:
            worker.stop(timeout=None)
    finally:
        if main:
            signal.signal(signal.SIGTERM, previous)


@s3.command("retry-all")
@click.confirmation_option(prompt="Retry every failed job in this queue?")
@click.pass_obj
def s3_retry_all(queue: S3Queue) -> None:
    click.echo(queue.retry_all())


@s3.command("retry")
@click.argument("ident", type=click.IntRange(min=1))
@click.pass_obj
def s3_retry(queue: S3Queue, ident: int) -> None:
    if not queue.retry(ident):
        raise click.ClickException("Job is not failed")


@s3.command("discard")
@click.argument("ident", type=click.IntRange(min=1))
@click.option(
    "--state",
    type=click.Choice(["failed", "ready", "scheduled", "blocked", "finished"]),
    default="failed",
    show_default=True,
)
@click.confirmation_option(prompt="Discard this job if its state still matches?")
@click.pass_obj
def s3_discard(queue: S3Queue, ident: int, state: str) -> None:
    if not queue.discard_job(ident, state=state):
        raise click.ClickException("Job missing, claimed or in another state")


@s3.command("pause")
@click.pass_obj
def s3_pause(queue: S3Queue) -> None:
    queue.set_paused(True)


@s3.command("resume")
@click.pass_obj
def s3_resume(queue: S3Queue) -> None:
    queue.set_paused(False)


@s3.command("sweep")
@click.option("--apply", is_flag=True, help="Delete unreferenced arguments after a dry run.")
@click.pass_obj
def s3_sweep(queue: S3Queue, apply: bool) -> None:
    click.echo(queue.sweep_arguments(dry_run=not apply))


@s3.command("result")
@click.argument("ident", type=click.IntRange(min=1))
@click.pass_obj
def s3_result(queue: S3Queue, ident: int) -> None:
    try:
        click.echo(repr(queue.result(ident)))
    except KeyError as exc:
        raise click.ClickException("No retained result") from exc


@s3.command("forget")
@click.argument("ident", type=click.IntRange(min=1))
@click.confirmation_option(prompt="Delete this result?")
@click.pass_obj
def s3_forget(queue: S3Queue, ident: int) -> None:
    if not queue.forget(ident):
        raise click.ClickException("No retained result")


if __name__ == "__main__":  # pragma: no cover
    main()
