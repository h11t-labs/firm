"""The same observable operations on all backends, with checks outside timed regions."""

from __future__ import annotations

from threading import Event, Lock, local
from time import perf_counter, sleep
from uuid import uuid4

from firm.queue import job
from firm.queue.claim import claim_ready
from firm.queue.enqueue import enqueue
from firm.queue.results import execute_claimed
from firm.ui.app import UIRequest

from .backend import Backend


def require(condition: bool, detail: str) -> None:
    if not condition:
        raise AssertionError(detail)


def audit(b: Backend, n: int, w: int, payload: str, batch: int) -> None:
    m = b.metrics
    key = uuid4().hex

    def write(i: int) -> None:
        b.log.record(key, correlation_id=str(i), data={"payload": payload})

    m.run("audit.record", n, w, write)
    # A new reader must see every acknowledged id exactly once.
    with b.audit() as reader:
        rows = reader.history(action=key, limit=n + 1)
        require(
            len(rows) == n and {int(row["correlation_id"]) for row in rows} == set(range(n)),
            "lost or duplicate event",
        )
        ids = [row["id"] for row in rows]

        def lookup(i: int) -> None:
            row = reader.get(ids[i])
            require(row is not None and row["data"]["payload"] == payload, "bad audit read")

        m.run("audit.lookup", n, w, lookup)
    if batch > 1:
        grouped = uuid4().hex

        def group(i: int) -> None:
            if b.engine is not None:
                with b.engine.begin() as conn:
                    for j in range(batch):
                        b.log.record(
                            grouped,
                            correlation_id=str(i * batch + j),
                            data={"payload": payload},
                            conn=conn,
                        )
            else:
                for j in range(batch):
                    b.log.record(
                        grouped, correlation_id=str(i * batch + j), data={"payload": payload}
                    )

        m.run(
            "audit.group",
            max(1, n // batch),
            w,
            group,
            batch=batch,
            mode="transaction" if b.engine is not None else "individual",
        )

        count = max(1, n // batch) * batch
        saved = b.log.history(action=grouped, limit=count + 1)
        require(
            len(saved) == count
            and {int(row["correlation_id"]) for row in saved} == set(range(count)),
            "missing batch member",
        )


def cache(b: Backend, n: int, w: int, payload: str, read_pct: int) -> None:
    store = b.cache
    m = b.metrics

    def put(i: int) -> None:
        require(store.set(str(i), payload), "cache write")

    def get(i: int) -> None:
        require(store.get(str(i)) == payload, "cache hit")

    def miss(i: int) -> None:
        require(store.get(f"absent-{i}") is None, "cache miss")

    m.run("cache.set", n, w, put)
    m.run("cache.hit", n, w, get)
    m.run("cache.miss", n, w, miss)
    counter = uuid4().hex
    m.run("cache.increment", n, w, lambda _: store.increment(counter))
    require(store.get(counter) == n, "lost counter update")
    mixed(b, n, w, payload, read_pct)


def mixed(b: Backend, n: int, w: int, payload: str, read_pct: int) -> None:
    def op(i: int) -> None:
        key = str(i)
        if i * 37 % 100 < read_pct:
            require(b.cache.get(key) == payload, "mixed read")
        else:
            require(b.cache.set(key, payload), "mixed write")

    b.metrics.run("cache.mixed", n, w, op, read_pct=read_pct)


def queue(b: Backend, n: int, w: int, payload: str, batch: int) -> None:
    m = b.metrics
    submitted: dict[int, float] = {}
    started: dict[int, float] = {}
    completed: set[int] = set()
    lock = Lock()
    lane = local()

    @job()
    def task(i: int, data: str) -> None:
        now = perf_counter()
        require(data == payload, "queue data")
        with lock:
            require(i not in started, "duplicate job")
            started[i] = now
            lane.job = i
        m.latency("enqueue_to_start", now - submitted[i])

    def publish(i: int) -> None:
        submitted[i] = perf_counter()
        if b.queue:
            b.queue.enqueue(task, i, payload)
        else:
            assert b.runtime
            enqueue(task, (i, payload), {}, runtime=b.runtime)

    def process(_: int) -> None:
        start = perf_counter()
        while True:
            if b.queue:
                claim = b.queue.claim()
                if claim:
                    m.latency("claim", perf_counter() - start)
                    from firm.queue.serialization import deserialize

                    args, kwargs = deserialize(claim.arguments)
                    task.perform(*args, **kwargs)
                    b.queue.acknowledge(claim)
                    ident = claim.id
                    break
            else:
                rt = b.runtime
                assert rt
                ids = claim_ready(rt.engine, rt.dialect, ["*"], 1, None)
                if ids:
                    m.latency("claim", perf_counter() - start)
                    ident = ids[0]
                    require(execute_claimed(rt, ident), "SQL execution failed")
                    break
            if perf_counter() - start > 30:
                raise TimeoutError("queue drain")
            sleep(0.001)
        with lock:
            require(ident not in completed, "repeated completion")
            completed.add(ident)
        m.latency("enqueue_to_finish", perf_counter() - submitted[lane.job])

    m.run("queue.enqueue", n, w, publish)
    m.run("queue.drain", n, w, process)
    require(len(completed) == n and set(started) == set(range(n)), "lost queue work")
    if batch > 1:
        size = max(1, n // batch) * batch

        def add(i: int) -> None:
            calls = []
            for j in range(n + i * batch, n + (i + 1) * batch):
                submitted[j] = perf_counter()
                calls.append((task, (j, payload), {}))
            if b.queue:
                b.queue.enqueue_many(calls)
            else:
                for _, args, kw in calls:
                    enqueue(task, args, kw, runtime=b.runtime)

        m.run(
            "queue.group",
            size // batch,
            w,
            add,
            batch=batch,
            mode="atomic" if b.queue else "individual",
        )
        m.run("queue.group_drain", size, w, process)
        require(
            len(completed) == n + size and set(started) == set(range(n + size)), "lost batch jobs"
        )


def channel(b: Backend, n: int, w: int, payload: str) -> None:
    m = b.metrics
    topic = uuid4().hex
    sent: dict[int, float] = {}
    seen: list[int] = []
    done = Event()

    def receive(data: bytes) -> None:
        i, _, value = data.partition(b":")
        ident = int(i)
        if value != payload.encode():
            m.error(ValueError("wrong message body"))
        m.latency("publish_to_receive", perf_counter() - sent[ident])
        seen.append(ident)
        if len(seen) >= n:
            done.set()

    with b.channel() as source:
        source.subscribe(topic, receive)

        def publish(i: int) -> None:
            sent[i] = perf_counter()
            source.broadcast(topic, f"{i}:{payload}")

        def finish() -> None:
            if not done.wait(60):
                raise TimeoutError(f"received {len(seen)} of {n}")

        m.run("channel.deliver", n, w, publish, finish=finish)
    require(sorted(seen) == list(range(n)), "lost or duplicate messages")
    for lane in range(w):
        require([i for i in seen if i % w == lane] == list(range(lane, n, w)), "message order")


def dashboard(b: Backend, n: int, w: int) -> None:
    for module, path in (
        ("audit", "/audit"),
        ("queue", "/jobs"),
        ("cache", "/cache"),
        ("channels", "/channels"),
    ):
        if b.client:
            path = "/audit/s3" if module == "audit" else "/s3/" + module

        def render(_: int, route: str = path) -> None:
            response = b.dashboard.handle(UIRequest("GET", route))
            require(
                response.status == 200 and bool(response.body),
                f"dashboard {route} {response.status}",
            )

        b.metrics.run(f"dashboard.{module}", n, w, render)


def verify(b: Backend, events: int) -> None:
    with b.metrics.phase("audit.verify", events, workers=1):
        report = b.log.verify(full=True)
        require(report.outcome == "ok", f"audit verification: {report.outcome}")


def maintenance(b: Backend, n: int, payload: str) -> None:
    """Archive a bounded prefix while new records arrive, then check guarded deletion."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from firm.audit.archive import Archive, Archiver
    from firm.audit.object_store import ObjectStore
    from tests.audit.conftest import MemoryS3

    size = min(100, n)
    b.log.grace = 0
    b.log.seal_batch_size = size
    b.log.sealer.run_once()
    # Keep the cold sink identical even on SQL-only runners.
    from contextlib import closing

    with closing(Archive(ObjectStore("cold", client=MemoryS3()))) as archive:
        worker = Archiver(b.log, archive, stream=b.log_id)
        worker.enable()
        gate = Barrier(2, timeout=60)

        def publish() -> None:
            gate.wait()
            for _ in range(n):
                b.log.record("new", data={"payload": payload})

        with (
            ThreadPoolExecutor(1) as pool,
            b.metrics.phase("audit.archive_with_writer", size, workers=1, writes=n),
        ):
            future = pool.submit(publish)
            gate.wait()
            receipt = worker.run_once(batch_size=size)
            future.result()
            require(receipt is not None and len(archive.read(receipt)) == size, "archive")
        b.log.max_age = 0.001
        sleep(0.01)
        with b.metrics.phase("audit.prune", size, workers=1):
            removed = b.log.retention.run_once()
            require(removed == size, "unexpected prune count")
        require(len(b.log.history(action="new", limit=n + 1)) == n, "pruned unarchived writes")
