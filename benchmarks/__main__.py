"""Run an isolated benchmark and emit newline-delimited JSON."""

from __future__ import annotations

import argparse
import json
import math
from time import perf_counter

from . import workloads as work
from .backend import open_backend
from .pressure import boundaries, pressure


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--backend",
        choices=["sqlite", "postgres", "mysql", "rustfs", "minio", "memory"],
        required=True,
    )
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 4])
    parser.add_argument("--items", type=int, default=32)
    parser.add_argument("--preload", type=int, default=0, help="Existing audit events")
    parser.add_argument("--payload", type=int, default=1024)
    parser.add_argument("--batch", type=int, default=10)
    parser.add_argument("--reads", type=int, nargs="+", default=[90])
    parser.add_argument("--duration", type=float, default=0, help="Extra mixed-cache soak seconds")
    parser.add_argument("--max-p99-ms", type=float)
    parser.add_argument(
        "--maintenance",
        action="store_true",
        help="Include concurrent archive and prune in the disposable fixture",
    )
    parser.add_argument(
        "--burst",
        action="store_true",
        help="Run a tenfold concurrency burst on mixed cache traffic",
    )
    parser.add_argument("--soak", choices=("cache", "audit"), default="cache")
    parser.add_argument("--audit-pressure", type=float, metavar="EVENTS_PER_SECOND")
    parser.add_argument("--capacity", type=int, default=64)
    parser.add_argument("--boundaries", action="store_true")
    args = parser.parse_args()
    if args.capacity < 1 or (
        args.audit_pressure is not None
        and (not math.isfinite(args.audit_pressure) or args.audit_pressure <= 0)
    ):
        parser.error("positive finite rate and positive capacity required")
    if not (
        args.items > 0
        and args.preload >= 0
        and 1 <= args.batch <= 128
        and args.payload > 0
        and args.duration >= 0
        and (not args.burst or args.workers[0] <= 25)
        and all(1 <= n <= 256 for n in args.workers)
        and all(0 <= n <= 100 for n in args.reads)
    ):
        parser.error("invalid workload size, batch, concurrency or read percentage")
    with open_backend(args.backend) as b:
        m = b.metrics
        n = args.items
        payload = "x" * args.payload
        if args.boundaries or args.audit_pressure:
            m.labels = {"payload": args.payload}
            if args.boundaries:
                boundaries(b, payload)
            if args.audit_pressure:
                for workers in args.workers:
                    pressure(b, payload, workers, n, args.audit_pressure, args.capacity)
            return
        events = args.preload
        initial = b.storage()
        if events:
            m.run(
                "audit.preload",
                events,
                1,
                lambda _: b.log.record("seed", data={"payload": payload}),
            )
        for w in args.workers:
            m.labels = {"payload": args.payload, "existing_events": events}
            work.audit(b, n, w, payload, args.batch)
            events += n + (max(1, n // args.batch) * args.batch if args.batch > 1 else 0)
            work.cache(b, n, w, payload, args.reads[0])
            for pct in args.reads[1:]:
                work.mixed(b, n, w, payload, pct)
            work.queue(b, n, w, payload, args.batch)
            work.channel(b, n, w, payload)
            work.dashboard(b, min(n, max(w, 10)), w)
        m.labels = {"payload": args.payload, "existing_events": events}
        work.verify(b, events)
        if args.burst:
            work.mixed(b, n, args.workers[0] * 10, payload, args.reads[0])
        deadline = perf_counter() + args.duration
        while perf_counter() < deadline:
            if args.soak == "audit":
                work.audit(b, n, args.workers[-1], payload, 1)
                m.labels["existing_events"] += n
            else:
                work.mixed(b, n, args.workers[-1], payload, args.reads[0])
        if args.maintenance:
            work.maintenance(b, n, payload)
        print(
            json.dumps(
                {"backend": args.backend, "phase": "storage", "growth_bytes": b.storage() - initial}
            ),
            flush=True,
        )
        if args.max_p99_ms and m.max_p99 > args.max_p99_ms:
            raise SystemExit("p99 latency exceeded the configured ceiling")


if __name__ == "__main__":
    main()
