"""Closed-loop phase timing and per-process resource and operation counters."""

from __future__ import annotations

import json
import math
import resource
import sys
import threading
from collections import Counter
from collections.abc import Callable, Generator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from time import perf_counter, process_time
from typing import Any


class Metrics:
    def __init__(self, backend: str) -> None:
        self.backend = backend
        self.lock = threading.Lock()
        self.io: Counter[str] = Counter()
        self.labels: dict[str, Any] = {}
        self.max_p99 = 0.0
        self.errors: Counter[str] = Counter()
        self.samples: dict[str, list[float]] = {}

    def count(self, name: str, amount: int = 1) -> None:
        with self.lock:
            self.io[name] += amount

    def error(self, exc: BaseException) -> None:
        with self.lock:
            self.errors[type(exc).__name__] += 1

    def latency(self, key: str, seconds: float) -> None:
        with self.lock:
            self.samples.setdefault(key, []).append(seconds * 1000)

    @contextmanager
    def phase(self, name: str, items: int, **extra: Any) -> Generator[dict[str, Any]]:
        self.samples = {}
        with self.lock:
            before = self.io.copy()
        cpu = process_time()
        start = perf_counter()
        try:
            yield extra
        except BaseException as exc:
            self.error(exc)
            raise
        finally:
            elapsed = perf_counter() - start
            usage = resource.getrusage(resource.RUSAGE_SELF)
            with self.lock:
                io = self.io - before
                errors = dict(self.errors)
                self.errors.clear()
                samples = self.samples.copy()
            latency = {}
            for key, values in samples.items():
                ordered = sorted(values)
                latency[key] = {
                    f"p{p}": round(ordered[math.ceil(p * len(ordered) / 100) - 1], 5)
                    for p in (50, 95, 99)
                }
                latency[key]["samples"] = len(ordered)
            items = extra.get("committed", items)
            row = {
                "backend": self.backend,
                **self.labels,
                **extra,
                "phase": name,
                "items": items,
                "seconds": elapsed,
                "items_s": items / elapsed if not errors else None,
                "cpu_seconds": process_time() - cpu,
                "peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
                "io": dict(io),
                "errors": errors,
                "ms": latency,
            }
            self.max_p99 = max(self.max_p99, latency.get("operation", {}).get("p99", 0))
            print(json.dumps(row), flush=True)
        if errors:
            raise RuntimeError(f"{name} reported {errors}")

    def run(
        self,
        name: str,
        n: int,
        workers: int,
        op: Callable[[int], Any],
        *,
        batch: int = 1,
        finish: Callable[[], Any] | None = None,
        **labels: Any,
    ) -> None:
        ready = threading.Barrier(workers + 1, timeout=60)
        start = threading.Event()

        def lane(index: int) -> None:
            ready.wait()
            start.wait()
            for i in range(index, n, workers):
                t = perf_counter()
                op(i)
                self.latency("operation", perf_counter() - t)

        with ThreadPoolExecutor(workers) as pool:
            futures = [pool.submit(lane, i) for i in range(workers)]
            ready.wait()
            with self.phase(name, n * batch, workers=workers, batch=batch, **labels):
                start.set()
                for future in futures:
                    future.result()
                if finish:
                    finish()


class MeasuredClient:
    """Count SDK operations, response retries, conflicts and object body bytes."""

    def __init__(self, client: Any, metrics: Metrics) -> None:
        self.client = client
        self.metrics = metrics

    def __getattr__(self, name: str) -> Any:
        target = getattr(self.client, name)
        if name not in {
            "get_object",
            "put_object",
            "delete_object",
            "delete_objects",
            "list_objects_v2",
            "head_object",
        }:
            return target

        def call(**kwargs: Any) -> Any:
            self.metrics.count(name)
            if name == "put_object":
                self.metrics.count("bytes_written", len(kwargs["Body"]))
            try:
                response = target(**kwargs)
            except Exception as exc:
                info = getattr(exc, "response", {})
                if info.get("Error", {}).get("Code") in (
                    "PreconditionFailed",
                    "412",
                    "ConditionalRequestConflict",
                ):
                    self.metrics.count("conflicts")
                self.metrics.count(
                    "sdk_retries", info.get("ResponseMetadata", {}).get("RetryAttempts", 0)
                )
                raise
            self.metrics.count(
                "sdk_retries", response.get("ResponseMetadata", {}).get("RetryAttempts", 0)
            )
            if name == "get_object":
                size = response.get("ContentLength")
                if size is None:
                    size = response["Body"].getbuffer().nbytes
                self.metrics.count("bytes_read", size)
            return response

        return call
