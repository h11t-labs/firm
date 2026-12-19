"""External merge for verified archive restores, independent of the destination.

Runs are private temporary files. Re-reading the same receipts reconstructs the
same ordered input after a crash. Only a single batch plus merge buffers is live.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Generator, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from heapq import merge
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ..log import AuditLog
    from ..prepared import PreparedEvent

from ..event_format import canonical
from ..object_store import ObjectConflict, Receipt
from .store import Archive, content_digest, entry_key


def _order(entry: dict[str, Any]) -> tuple[int, tuple[str, str, str]]:
    return entry["original_id"], entry_key(entry)


def _merged(paths: list[Path]) -> Iterator[dict[str, Any]]:
    with ExitStack() as stack:
        inputs = [map(json.loads, stack.enter_context(path.open("rb"))) for path in paths]
        previous = None
        for item in merge(*inputs, key=_order):
            if previous and entry_key(previous) == entry_key(item):
                if content_digest(previous) != content_digest(item):
                    raise ObjectConflict("conflicting archive source identity")
                continue
            yield item
            previous = item


class Restore:
    """A repeatable, verified stream with a content-bound recovery identity."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.sources: set[tuple[str, str]] = set()
        self.count = 0
        self.reused = False
        self.identity = ""

    def __iter__(self) -> Iterator[dict[str, Any]]:
        with self.path.open("rb") as handle:
            yield from map(json.loads, handle)

    def __len__(self) -> int:
        return self.count

    def finish(self, paths: list[Path]) -> None:
        previous = None
        checksum = hashlib.sha256()
        with self.path.open("wb") as out:
            for entry in _merged(paths):
                raw = canonical(entry) + b"\n"
                checksum.update(raw)
                out.write(raw)
                self.sources.add((entry["source"], entry["stream"]))
                self.count += 1
                self.reused |= previous == entry["original_id"]
                previous = entry["original_id"]
        self.identity = checksum.hexdigest()


@contextmanager
def verified_input(
    archive: Archive, receipts: Sequence[Receipt | str]
) -> Generator[Restore, None, None]:
    if not receipts:
        raise ValueError("empty archive selection")
    with TemporaryDirectory(prefix="firm-restore-") as directory:
        root = Path(directory)
        paths = []
        for i, receipt in enumerate(receipts):
            path = root / f"batch-{i}"
            with path.open("wb") as out:
                for item in sorted(archive.read(receipt), key=_order):
                    out.write(canonical(item) + b"\n")
            paths.append(path)
        level = 0
        while len(paths) > 16:
            combined = []
            for i in range(0, len(paths), 16):
                path = root / f"merge-{level}-{i}"
                group = paths[i : i + 16]
                with path.open("wb") as out:
                    for entry in _merged(group):
                        out.write(canonical(entry) + b"\n")
                for old in group:
                    old.unlink()
                combined.append(path)
            paths = combined
            level += 1
        result = Restore(root / "verified")
        result.finish(paths)
        yield result


def restore_stream(entries: Restore, target: AuditLog) -> int:
    """Resume only the same verified selection on an isolated destination."""
    from ..integrity import new_ulid
    from ..prepared import PreparedEvent
    from ..storage.s3.journal import page_number
    from ..storage.s3.store import S3Storage
    from .store import _native_row

    storage = target.storage
    if not isinstance(storage, S3Storage):
        raise ValueError("restore_s3 requires S3Storage")
    native = entries.sources == {("s3", storage.stream)}
    if native and entries.reused:
        raise ValueError("source reused ids; restore these batches into separate targets")
    state = storage.layout.root + "state/restore.json"
    current = storage.store.read_tagged(state)
    if not current:
        if not storage.is_empty():
            raise ValueError("restore requires an empty target stream")
        initial = canonical({"input": entries.identity, "seed": new_ulid(), "position": 0})
        if not storage.store.swap(state, initial, etag=None):
            raise ObjectConflict("another restore started")
        current = storage.store.read_tagged(state)
    if not current:
        raise ObjectConflict("missing restore checkpoint")
    checkpoint = json.loads(current[0])
    if checkpoint["input"] != entries.identity or checkpoint.get("done"):
        raise ValueError("restore requires an empty target stream or the same interrupted input")
    previous = -1
    for pos, entry in enumerate(entries, 1):
        ident = entry["original_id"] if native else pos
        number = page_number(ident)
        if pos > checkpoint["position"]:
            if number > previous + 1:
                storage.store.ensure_marker(
                    f"{storage.layout.root}restore-gaps/{number}-{previous}"
                )
            if native:
                row = _native_row(entry)
                row.pop("id")
                prepared = PreparedEvent(canonical(row).decode())
            else:
                prepared = _convert(target, entry, checkpoint["seed"], pos)
            storage.journal.append(prepared, restore_id=ident)
            if pos % 256 == 0 or pos == len(entries):
                checkpoint.update(position=pos, done=pos == len(entries))
                if not storage.store.swap(state, canonical(checkpoint), etag=current[1]):
                    raise ObjectConflict("concurrent restore")
                current = storage.store.read_tagged(state)
                if not current or json.loads(current[0]) != checkpoint:
                    raise ObjectConflict("restore checkpoint changed")
        previous = number
    return len(entries)


def _convert(target: AuditLog, entry: dict[str, Any], seed: str, position: int) -> PreparedEvent:
    from ..event_format import read_event
    from ..events import Ref, build_values
    from ..integrity import _encode_crockford
    from ..prepared import freeze_values
    from .store import provenance

    row = read_event(entry["event"])
    random = int.from_bytes(hashlib.sha256(canonical([seed, position])).digest()[:10], "big")
    values = build_values(
        action=row["action"],
        subject=Ref(row["subject_type"], row["subject_id"], row["subject_label"]),
        actor=Ref(row["actor_type"], row["actor_id"], row["actor_label"]),
        data=row["data"],
        changes=row["changes"],
        references=[Ref(**r) for r in row["references"]],
        context=row["context"],
        correlation_id=row["correlation_id"],
        created_at=row["created_at"],
        identity=seed[:10] + _encode_crockford(random, 16),
        key=target._key,
    )
    return freeze_values({**values, "provenance": provenance(entry)})
