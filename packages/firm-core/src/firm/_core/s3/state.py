"""Small, independent JSON documents with optimistic concurrency on S3."""

from __future__ import annotations

import json
import random
import time
from collections.abc import Callable
from typing import Any, Self, TypeVar
from uuid import uuid4

from .objects import ObjectConflict, ObjectStore, error_code

T = TypeVar("T")
Document = dict[str, Any]


def encode(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


class Documents:
    """One conditional PUT per mutation. Never retry an ambiguous network error."""

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str,
        kind: str,
        client: Any = None,
        region: str | None = None,
        endpoint_url: str | None = None,
    ) -> None:
        self.store = ObjectStore(
            bucket,
            prefix=prefix,
            client=client,
            region=region,
            endpoint_url=endpoint_url,
            total_attempts=1,
        )
        self.root = f"{self.store.prefix}{kind}/v1/"

    def _read(self, key: str) -> tuple[Document, str | None]:
        current = self.store.read_tagged(key)
        if current is None:
            return {}, None
        doc = json.loads(current[0])
        if not isinstance(doc, dict) or not doc.get("revision"):
            raise ObjectConflict("invalid S3 state document")
        return doc, current[1]

    def _change(self, key: str, edit: Callable[[Document], tuple[bool, T]]) -> T:
        """Replay a side-effect-free edit only after a definite conditional conflict."""
        for attempt in range(32):
            doc, tag = self._read(key)
            dirty, result = edit(doc)
            if not dirty:
                return result
            # Fence ABA even if two successive values and timestamps are identical.
            doc["revision"] = uuid4().hex
            if self.store.swap(key, encode(doc), etag=tag):
                return result
            time.sleep(random.uniform(0, min(0.001 * 2**attempt, 0.1)))
        raise ObjectConflict("S3 state remained busy after 32 conditional writes")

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
