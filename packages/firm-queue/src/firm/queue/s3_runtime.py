"""Scoped routing for producers and threaded workers over named S3 queues."""

from __future__ import annotations

from collections.abc import Callable, Generator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING
from uuid import uuid4

from .._core.poller import InterruptiblePoller
from .hooks import HOOKS

if TYPE_CHECKING:
    from .s3 import Claim, S3Queue

_routes: ContextVar[dict[str, S3Queue] | None] = ContextVar("firm_s3_queues", default=None)


def destination(name: str) -> S3Queue | None:
    routes = _routes.get()
    if routes is None:
        return None
    if name not in routes:
        raise ValueError(f"No S3 queue configured for {name!r}")
    return routes[name]


@contextmanager
def use_s3(*queues: S3Queue) -> Generator[None]:
    """Bind decorated jobs to caller-owned queues for this thread or async task."""
    routes = {q.name: q for q in queues}
    if not queues or len(routes) != len(queues):
        raise ValueError("provide distinct named S3 queues")
    token = _routes.set(routes)
    try:
        yield
    finally:
        _routes.reset(token)


@contextmanager
def handler_scope(queue: S3Queue) -> Generator[None]:
    routes = _routes.get() or {}
    with use_s3(*{**routes, queue.name: queue}.values()):
        yield


class _Heartbeat(InterruptiblePoller):
    def __init__(self, queues: tuple[S3Queue, ...], threads: int, shard: int, shards: int) -> None:
        super().__init__(30, name="firm-s3-heartbeat", on_error=queues[0].on_error)
        self.queues = queues
        self.threads = threads
        self.shard = shard
        self.shards = shards
        self.ident = uuid4().hex
        self._initial = True

    def poll(self) -> int:
        if self._initial:
            self._initial = False
            return 0
        self.register()
        return 0

    def register(self) -> None:
        for queue in self.queues:
            try:
                queue.update_worker(self.ident, self.threads, shard=self.shard, shards=self.shards)
            except Exception as exc:
                queue.on_error(exc)

    def on_stop(self) -> None:
        for queue in self.queues:
            try:
                queue.update_worker(self.ident, None)
            except Exception as exc:
                queue.on_error(exc)


class _IndexRefresh(InterruptiblePoller):
    """Refresh hints independently of job execution and heartbeat deadlines."""

    def __init__(self, queues: tuple[S3Queue, ...], interval: float) -> None:
        if not 0 < interval < float("inf"):
            raise ValueError("positive index interval required")
        super().__init__(interval, name="firm-s3-index", on_error=queues[0].on_error)
        self.queues = queues

    def poll(self) -> int:
        for queue in self.queues:
            if self.stopping:
                break
            try:
                queue.refresh_claim_index()
            except Exception as exc:
                queue.on_error(exc)
        return 0


def claim_next(
    select_candidate: Callable[[], tuple[S3Queue, int] | None],
    stopping: Callable[[], bool] | None,
    blocked: dict[S3Queue, set[str]],
) -> tuple[S3Queue, Claim] | None:
    """Only lost races consume the retry budget. Discards make forward progress."""
    races = 0
    while races < 32 and not (stopping and stopping()):
        selected = select_candidate()
        if selected is None or (stopping and stopping()):
            break
        queue, ident = selected
        claim, raced = queue._take(ident, blocked[queue])
        if claim is not None:
            return queue, claim
        races += raced
    return None


class S3Worker(InterruptiblePoller):
    """Poll named queues in order. Each execution lane claims its own lease."""

    def __init__(
        self,
        *queues: S3Queue,
        threads: int = 1,
        polling_interval: float = 1.0,
        shard: int = 0,
        shards: int = 1,
        global_priority: bool = False,
        index_interval: float | None = None,
    ) -> None:
        if not queues or len({q.name for q in queues}) != len(queues):
            raise ValueError("provide distinct named S3 queues")
        if type(threads) is not int or threads < 1 or not 0 < polling_interval < float("inf"):
            raise ValueError("positive threads and polling interval required")
        self.queues = queues
        self.threads = threads
        if type(shard) is not int or type(shards) is not int or not 0 <= shard < shards:
            raise ValueError("expected 0 <= shard < shards")
        self.shard = shard
        self.shards = shards
        self.global_priority = global_priority
        self._index = _IndexRefresh(queues, index_interval) if index_interval is not None else None
        self._heartbeat = _Heartbeat(queues, threads, shard, shards)
        self._pool: ThreadPoolExecutor | None = None
        super().__init__(
            0, idle_interval=polling_interval, name="firm-s3-worker", on_error=queues[0].on_error
        )

    def on_start(self) -> None:
        if self.threads > 1:
            self._pool = ThreadPoolExecutor(self.threads, thread_name_prefix="firm-s3-job")
        self._heartbeat.register()
        self._heartbeat.start()
        if self._index:
            self._index.start()
        HOOKS.fire("worker_start")

    def on_stop(self) -> None:
        HOOKS.fire("worker_stop")
        if self._pool:
            self._pool.shutdown(wait=True)
            self._pool = None
        if self._index:
            self._index.stop(timeout=None)
        self._heartbeat.stop(timeout=None)
        HOOKS.fire("worker_exit")

    def update_queues(self, *queues: S3Queue) -> None:
        """Extend a running worker's selection without interrupting active handlers."""
        names = {queue.name for queue in queues}
        if len(names) != len(queues) or not {q.name for q in self.queues} <= names:
            raise ValueError("queue discovery may only extend the selection")
        self.queues = queues
        self._heartbeat.queues = queues
        if self._index:
            self._index.queues = queues

    def run_once(self) -> bool:
        if self.stopping:
            return False
        queues = self.queues
        with use_s3(*queues):
            if self.global_priority and len(queues) > 1:
                return self._run_global(queues)
            return any(
                not self.stopping
                and q.run_once(
                    shard=self.shard, shards=self.shards, _stopping=lambda: self.stopping
                )
                for q in queues
            )

    def _run_global(self, queues: tuple[S3Queue, ...]) -> bool:
        """Revalidate the whole selection before competing for one exact job."""
        queues[0]._check_sync()

        blocked: dict[S3Queue, set[str]] = {q: set() for q in queues}

        def rank() -> list[tuple[tuple[int, bool, str, int], str, S3Queue]]:
            return [
                (rank, q.name, q)
                for q in queues
                if (rank := q._next_rank(self.shard, self.shards, blocked[q])) is not None
            ]

        def select_candidate() -> tuple[S3Queue, int] | None:
            for _ in range(32):
                ranked = rank()
                if not ranked or self.stopping:
                    return None
                if rank() == ranked:
                    best, _, selected = min(ranked, key=lambda item: item[:2])
                    return selected, best[-1]
            return None

        result = claim_next(select_candidate, lambda: self.stopping, blocked)
        return bool(result and result[0]._execute(result[1]))

    def drain(self, limit: int = 100) -> int:
        if limit < 0:
            raise ValueError("negative drain limit")
        count = 0
        while count < limit and self.run_once():
            count += 1
        return count

    def poll(self) -> int:
        if self._pool is None:
            return int(self.run_once())
        tasks = [self._pool.submit(self.run_once) for _ in range(self.threads)]
        count = 0
        for task in tasks:
            try:
                count += int(task.result())
            except Exception as exc:
                self.queues[0].on_error(exc)
        return count
