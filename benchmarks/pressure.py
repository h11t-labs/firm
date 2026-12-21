"""Measure audit page boundaries and open-loop overload on a fresh fixture."""

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from time import perf_counter, sleep
from uuid import uuid4

from .backend import Backend
from .workloads import require


def boundaries(b: Backend, payload: str) -> None:
    key = uuid4().hex
    start = 1
    for end in (254, 255, 256, 257, 510, 511, 512, 513):
        with b.metrics.phase("audit.boundary", end - start + 1, workers=1, first=start, last=end):
            for i in range(start, end + 1):
                t = perf_counter()
                b.log.record(
                    key,
                    subject=("Invoice", i),
                    actor=("User", i),
                    correlation_id=str(i),
                    data={"payload": payload},
                )
                b.metrics.latency("operation", perf_counter() - t)
        start = end + 1
    with b.audit() as reader:
        rows = reader.history(action=key, limit=514)
        require([r["id"] for r in rows] == list(range(513, 0, -1)), "unexpected boundary IDs")


def pressure(b: Backend, payload: str, workers: int, n: int, rate: float, capacity: int) -> None:
    """Reject at the load generator before submission once the in-flight window fills."""
    key = uuid4().hex
    m = b.metrics
    accepted = set()

    def write(i: int, due: float) -> None:
        b.log.record(key, correlation_id=str(i), data={"payload": payload})
        m.latency("operation", perf_counter() - due)

    with (
        m.phase(
            "audit.pressure", n, workers=workers, offered=n, target_rate=rate, capacity=capacity
        ) as stats,
        ThreadPoolExecutor(workers) as pool,
    ):
        pending = set()
        start = perf_counter()
        peak = 0
        for i in range(n):
            due = start + i / rate
            delay = due - perf_counter()
            if delay > 0:
                sleep(delay)
            if pending:
                done, pending = wait(pending, timeout=0, return_when=FIRST_COMPLETED)
                for future in done:
                    future.result()
                if len(pending) >= capacity:
                    continue
            accepted.add(str(i))
            pending.add(pool.submit(write, i, due))
            peak = max(peak, len(pending))
        drain = perf_counter()
        for future in pending:
            future.result()
        stats.update(
            committed=len(accepted),
            rejected=n - len(accepted),
            peak_slots=peak,
            drain_seconds=perf_counter() - drain,
        )
    with b.audit() as reader:
        rows = reader.history(action=key, limit=n + 1)
        require(
            len(rows) == len(accepted) and {r["correlation_id"] for r in rows} == accepted,
            "lost or duplicated acknowledged write",
        )
