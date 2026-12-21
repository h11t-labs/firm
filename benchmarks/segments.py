"""Isolated publication experiments. Never read or modify a logs/v1 namespace."""

from __future__ import annotations

import argparse
import json
from time import perf_counter
from typing import Any

from firm._core.s3.objects import ObjectConflict, ObjectStore, digest
from firm.audit import PreparedEvent
from firm.audit.event_format import canonical

from .backend import open_backend
from .packed import Packed


class Prototype:
    """One writer's local index. A cold start reconstructs it from the committed chain."""

    def __init__(self, store: ObjectStore, protocol: str) -> None:
        if protocol not in ("slots", "manifest"):
            raise ValueError(protocol)
        self.store = store
        self.root = store.prefix + "experiments/" + protocol + "/"
        self.slots = protocol == "slots"
        self.latest = ""
        self.generation = 0
        self.entries: dict[str, tuple[int, str]] = {}

    def refresh(self) -> str | None:
        tag = None
        if self.slots:
            keys, _ = self.store.list_keys(self.root + "slots/", limit=1)
            key = keys[0] if keys else ""
        else:
            head = self.store.read_tagged(self.root + "head")
            key, tag = (head[0].decode(), head[1]) if head else ("", None)
        chain: list[tuple[str, dict[str, Any]]] = []
        visited = set()
        while key != self.latest:
            if not key.startswith(self.root) or key in visited:
                raise ObjectConflict("broken prototype chain")
            visited.add(key)
            body = self.store.read(key)[0]
            if not self.slots and key != self.root + "data/" + digest(body):
                raise ObjectConflict("invalid segment digest")
            part = json.loads(body)
            chain.append((key, part))
            key = part["previous"]
        for key, part in reversed(chain):
            if part["generation"] != self.generation + 1 or part["first"] != len(self.entries) + 1:
                raise ObjectConflict("unexpected segment coordinates")
            for body in part["events"]:
                entry = PreparedEvent(body).entry_id
                if entry in self.entries:
                    raise ObjectConflict("duplicate committed event")
                self.entries[entry] = (len(self.entries) + 1, digest(body.encode()))
            self.latest = key
            self.generation += 1
        return tag

    def publish(self, batch: list[PreparedEvent]) -> list[int]:
        unique = {e.entry_id: e.body for e in batch}
        if not batch or len(unique) != len(batch):
            raise ValueError("expected distinct entries")
        for _ in range(64):
            tag = self.refresh()
            fresh = []
            for entry, body in unique.items():
                current = self.entries.get(entry)
                if current is None:
                    fresh.append(body)
                elif current[1] != digest(body.encode()):
                    raise ObjectConflict("different content for this audit entry")
            if not fresh:
                return [self.entries[k][0] for k in unique]
            generation = self.generation + 1
            body = canonical(
                {
                    "previous": self.latest,
                    "generation": generation,
                    "first": len(self.entries) + 1,
                    "events": fresh,
                }
            )
            if self.slots:
                key = self.root + f"slots/{10**20 - 1 - generation:020d}"
                won = self.store.swap(key, body, etag=None)
            else:
                key = self.root + "data/" + digest(body)
                self.store.put(key, body)
                won = self.store.swap(self.root + "head", key.encode(), etag=tag)
            if won:
                for value in fresh:
                    self.entries[PreparedEvent(value).entry_id] = (
                        len(self.entries) + 1,
                        digest(value.encode()),
                    )
                self.latest = key
                self.generation = generation
                return [self.entries[k][0] for k in unique]
        raise TimeoutError("publication contention")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=["memory", "rustfs", "minio"], required=True)
    parser.add_argument("--items", type=int, default=512)
    parser.add_argument("--batch", type=int, default=64)
    args = parser.parse_args()
    if args.items < 1 or not 1 <= args.batch <= 256:
        parser.error("invalid size")
    with open_backend(args.backend) as b:
        store = ObjectStore(**b.options)
        events = [
            b.log.prepare("write", correlation_id=str(i), data={"payload": "x" * 1024})
            for i in range(args.items)
        ]
        for mode in ("individual", "grouped", "slots", "manifest", "packed"):
            packed = Packed(store) if mode == "packed" else None
            writer = Prototype(store, mode) if mode in ("slots", "manifest") else None
            if mode == "grouped":
                from uuid import uuid4

                b.log_id = str(uuid4())
                b.log = b.stack.enter_context(b.audit())
            with b.metrics.phase(
                "segments." + mode, args.items, workers=1, payload=1024, group_size=args.batch
            ):
                for i in range(0, args.items, args.batch):
                    group = events[i : i + args.batch]
                    start = perf_counter()
                    if packed:
                        packed.publish(group)
                    elif writer:
                        writer.publish(group)
                    elif mode == "grouped":
                        b.log.write_many(group)
                    else:
                        for event in group:
                            b.log.write(event)
                    b.metrics.latency("group", perf_counter() - start)
            with b.metrics.phase("reconcile." + mode, args.items, workers=1):
                if packed:
                    reader_packed = Packed(store)
                    if list(reader_packed.history("write")) != list(
                        reversed(list(enumerate(events, 1)))
                    ):
                        raise AssertionError("incorrect packed history")
                elif writer:
                    cold = Prototype(store, mode)
                    cold.refresh()
                    expected = {
                        e.entry_id: (i, digest(e.body.encode())) for i, e in enumerate(events, 1)
                    }
                    if cold.entries != expected:
                        raise AssertionError("incorrect replay")
                else:
                    with b.audit() as reader:
                        rows = reader.history(action="write", limit=args.items + 1)
                        if [r["correlation_id"] for r in rows] != [
                            str(i) for i in reversed(range(args.items))
                        ]:
                            raise AssertionError("incorrect history")


if __name__ == "__main__":
    main()
