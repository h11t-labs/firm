"""Small, independent JSON documents with optimistic concurrency on S3."""

from __future__ import annotations

import json
import random
import re
import threading
import time
from collections.abc import Callable
from typing import Any, Self, TypeVar
from uuid import uuid4

from . import warn_alpha
from .admission import Publisher
from .objects import ObjectConflict, ObjectStore, error_code

T = TypeVar("T")
Document = dict[str, Any]


def encode(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


class Documents(Publisher):
    """One conditional PUT per mutation. Never retry an ambiguous network error."""

    version = "v1"

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str,
        kind: str,
        client: Any = None,
        max_publishers: int | None = None,
        region: str | None = None,
        endpoint_url: str | None = None,
    ) -> None:
        super().__init__(max_publishers)
        warn_alpha()
        self.store = ObjectStore(
            bucket,
            prefix=prefix,
            client=client,
            region=region,
            endpoint_url=endpoint_url,
            total_attempts=1,
        )
        # Bounded stripes keep local updates to hot keys out of the CAS retry loop.
        self._edits = tuple(threading.RLock() for _ in range(64))
        self.root = f"{self.store.prefix}{kind}/{self.version}/"

    def _read(self, key: str) -> tuple[Document, str | None]:
        return self._decode(key, self.store.read_tagged(key))

    def _decode(self, key: str, current: tuple[bytes, str] | None) -> tuple[Document, str | None]:
        if current is None:
            return {}, None
        if current[0] == b"" and isinstance(self, Paged):
            return {"sequence": (self._number(key) + 1) * PAGE_SIZE, "retired": True}, current[1]
        doc = json.loads(current[0])
        if not isinstance(doc, dict) or not doc.get("revision"):
            raise ObjectConflict("invalid S3 state document")
        return doc, current[1]

    def _change(self, key: str, edit: Callable[[Document], tuple[bool, T]]) -> T:
        """Replay a side-effect-free edit only after a definite conditional conflict."""
        with self._edits[hash(key) % len(self._edits)]:
            return self._conditional_edit(key, edit)

    def _conditional_edit(self, key: str, edit: Callable[[Document], tuple[bool, T]]) -> T:
        doc, tag = self._read(key)
        for attempt in range(32):
            dirty, result = edit(doc)
            if not dirty:
                return result
            # Fence ABA even if two successive values and timestamps are identical.
            doc["revision"] = uuid4().hex
            data = b"" if isinstance(self, Paged) and doc.get("retired") else encode(doc)
            if self.store.swap(key, data, etag=tag):
                return result
            # A client may retry a committed PUT and surface its second attempt's
            # precondition failure. Reconcile this revision before replaying.
            time.sleep(random.uniform(0, min(0.001 * 2**attempt, 0.1)))
            saved = self.store.read_tagged(key)
            if data and saved is not None and saved[0] == data:
                return result
            # Reuse the winner for the next conditional edit across cache, queue and channel.
            doc, tag = self._decode(key, saved)
        raise ObjectConflict("S3 state remained busy after 32 conditional writes")

    def _directory(self, cursor: str, limit: int, *, prefix: str = "") -> tuple[list[str], str]:
        if (cursor and not re.fullmatch("[0-9a-f]{64}", cursor)) or not 1 <= limit <= 100:
            raise ValueError("invalid cursor or page size")
        if not re.fullmatch("[0-9a-f]{0,64}", prefix) or (cursor and not cursor.startswith(prefix)):
            raise ValueError("invalid digest prefix or cursor")
        keys, end = self.store.list_keys(
            self.root + prefix, after=self.root + cursor if cursor else "", limit=limit
        )
        return keys, "" if end else keys[-1].removeprefix(self.root)

    def _remove(self, key: str, tag: str) -> bool:
        try:
            self.store.delete_if_match(key, tag)
        except Exception as exc:
            if error_code(exc) in {"PreconditionFailed", "ConditionalRequestConflict", "412"}:
                return False
            raise
        return True

    def close(self) -> None:
        self.store.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


PAGE_SIZE = 128
_LAST = 10**20 - 1


class Paged(Documents):
    """Fixed id ranges, newest first. Page zero doubles as the stream directory entry.

    A page is sealed for append before its successor can be created. A retired
    range retains a zero-byte fence so delayed creators can never reuse ids.
    """

    version = "v2"

    def _prefix(self, base: str) -> str:
        return f"{self.root.rstrip('/')}-pages/{base.removeprefix(self.root)}/"

    def _page(self, base: str, number: int) -> str:
        return base if not number else f"{self._prefix(base)}{_LAST - number:020d}"

    def _number(self, key: str) -> int:
        return 0 if key.startswith(self.root) else _LAST - int(key.rsplit("/", 1)[1])

    def _latest(self, base: str) -> int:
        keys, _ = self.store.list_keys(self._prefix(base), limit=1)
        return self._number(keys[0]) if keys else 0

    def _pages(self, base: str) -> list[tuple[str, str | None]]:
        pages = list(self.store.iter_objects(self._prefix(base), skip_empty=True))
        pages.reverse()
        return [(base, None), *pages]

    def _append(self, base: str, insert: Callable[[Document, int], bool], *, count: int = 1) -> int:
        number = self._latest(base)
        while True:

            def add(doc: Document, page: int = number) -> tuple[bool, int]:
                ident = doc.get("sequence", page * PAGE_SIZE) + 1
                if ident > (page + 1) * PAGE_SIZE:
                    return False, 0
                doc["sequence"] = ident + count - 1
                if doc["sequence"] > (page + 1) * PAGE_SIZE or not insert(doc, ident):
                    # End a byte-limited page early. Unused sequence numbers are gaps.
                    doc["sequence"] = (page + 1) * PAGE_SIZE
                    return True, 0
                return True, ident

            ident = self._change(self._page(base, number), add)
            if ident:
                return ident
            number += 1

    def _retire_if_empty(self, doc: Document, field: str) -> None:
        if doc.get("sequence") and not doc[field] and doc["sequence"] % PAGE_SIZE == 0:
            doc["retired"] = True
