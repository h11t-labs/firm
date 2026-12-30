"""S3 cache. One independently replaceable object per normalized key."""

from __future__ import annotations

import fnmatch
import math
from base64 import b64decode, b64encode
from collections import OrderedDict
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from datetime import datetime, timedelta
from threading import Lock
from typing import Any

from .._core.clock import now_utc
from .._core.poller import default_on_error
from .._core.s3.objects import ObjectConflict, digest
from .._core.s3.state import Document
from .entries import compute_byte_size
from .keys import normalize_key
from .s3_batch import BatchEntries
from .s3_expiry import S3Expiry
from .serialization import Coder, JSONCoder, build_encrypted_coder
from .store import TWO_WEEKS_SECONDS

_MISS = object()


class S3Cache(BatchEntries):
    """Cache with atomic per-key updates, read-time expiry and explicit cleanup."""

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str = "firm-cache",
        client: Any = None,
        max_publishers: int | None = None,
        region: str | None = None,
        endpoint_url: str | None = None,
        searchable_keys: bool = False,
        local_cache_bytes: int = 0,
        max_age: float | None = TWO_WEEKS_SECONDS,
        max_entries: int | None = None,
        max_size: int | None = None,
        expiry_batch_size: int = 100,
        auto_expire: bool = False,
        background_expiry: bool = False,
        expiry_interval: float = 60,
        max_key_bytesize: int = 1024,
        coder: Coder | None = None,
        encrypt_key: str | bytes | Sequence[str | bytes] | None = None,
        on_error: Callable[[BaseException], None] | None = None,
    ) -> None:
        if any(v is not None and (type(v) is not int or v < 0) for v in (max_size, max_entries)):
            raise ValueError("invalid cache limits")
        if (
            type(expiry_batch_size) is not int
            or expiry_batch_size < 1
            or not 0 < expiry_interval < math.inf
        ):
            raise ValueError("invalid expiry batch size or interval")
        if type(local_cache_bytes) is not int or local_cache_bytes < 0:
            raise ValueError("invalid local cache size")
        self.searchable_keys = searchable_keys
        self._names: dict[str, tuple[str, str | None]] = {}
        self._local_budget = local_cache_bytes
        self._local_size = 0
        self._local: OrderedDict[str, tuple[bytes, str]] = OrderedDict()
        self._local_lock = Lock()
        self.max_size = max_size
        self.max_entries = max_entries
        self.expiry_batch_size = expiry_batch_size
        self.auto_expire = auto_expire
        self.encrypted = encrypt_key is not None
        base = coder or JSONCoder()
        self.coder = build_encrypted_coder(base, encrypt_key) if encrypt_key is not None else base
        self.max_age = max_age
        self.max_key_bytesize = max_key_bytesize
        self.on_error = on_error if on_error is not None else default_on_error
        super().__init__(
            bucket,
            prefix=prefix,
            kind="entries",
            client=client,
            max_publishers=max_publishers,
            region=region,
            endpoint_url=endpoint_url,
        )

        self.expiry = S3Expiry(self, expiry_interval, background_expiry)
        if auto_expire or background_expiry:
            self.expiry.start()

    def summary(self) -> dict[str, int]:
        return self.overview(0)["summary"]

    def overview(self, limit: int = 25) -> Document:
        return self.expiry.overview(limit)

    def close(self) -> None:
        self.expiry.shutdown()
        with self._local_lock:
            self._local.clear()
            self._local_size = 0
        super().close()

    def _store_value(self, doc: Document, key: str | bytes, data: bytes) -> None:
        now = now_utc().isoformat()
        doc.setdefault("inserted", doc.get("created", now))
        size = compute_byte_size(normalize_key(key, self.max_key_bytesize), data, self.encrypted)
        if self.searchable_keys:
            doc["key_name"] = b64encode(normalize_key(key, self.max_key_bytesize)).decode()
        else:
            doc.pop("key_name", None)
        doc.update(created=now, value=b64encode(data).decode(), byte_size=size)

    def _key(self, key: str | bytes) -> str:
        return self.root + digest(normalize_key(key, self.max_key_bytesize))

    def _live(self, doc: Document, at: datetime | None = None) -> bool:
        return bool(doc) and (
            self.max_age is None
            or datetime.fromisoformat(doc["created"])
            >= (at or now_utc()) - timedelta(seconds=self.max_age)
        )

    def _value(self, doc: Document, *, strict: bool = False, at: datetime | None = None) -> Any:
        if self._live(doc, at):
            try:
                return self.coder.loads(b64decode(doc["value"], validate=True))
            except Exception as exc:
                if strict:
                    raise ValueError("unreadable cache entry, refusing to overwrite") from exc
                raise
        return _MISS

    def _validated(self, path: str) -> Document:
        if not self._local_budget:
            return self._resolve_entry(path, self.store.read_tagged(path), write=False)[0]
        with self._local_lock:
            cached = self._local.get(path)
        current = self.store.read_tagged(path, cached=cached)
        doc, _ = self._resolve_entry(path, current, write=False)
        with self._local_lock:
            previous = self._local.pop(path, None)
            if previous:
                self._local_size -= len(previous[0])
            if current and len(current[0]) <= self._local_budget:
                self._local[path] = current
                self._local_size += len(current[0])
                while self._local_size > self._local_budget:
                    self._local_size -= len(self._local.popitem(last=False)[1][0])
        return doc

    def _get(self, key: str | bytes, *, strict: bool = False) -> Any:
        path = self._key(key)
        try:
            return self._value(self._validated(path), strict=strict)
        except Exception as exc:
            self.on_error(exc)
            if strict:
                raise
            return _MISS

    def get(self, key: str | bytes) -> Any:
        value = self._get(key)
        return None if value is _MISS else value

    def exist(self, key: str | bytes) -> bool:
        return self._get(key) is not _MISS

    def set(self, key: str | bytes, value: Any, *, unless_exist: bool = False) -> bool:

        def write(doc: Document) -> tuple[bool, bool]:
            if unless_exist and self._live(doc):
                return False, False
            self._store_value(doc, key, blob)
            return True, True

        with self._publish_slot():
            blob = self.coder.dumps(value)
            written = self._change(self._key(key), write)
        if self.auto_expire and written:
            self.expiry.maybe_trigger()
        return written

    def fetch(
        self, key: str | bytes, default: Any, *, force: bool = False, skip_nil: bool = False
    ) -> Any:
        if not force and (value := self._get(key, strict=True)) is not _MISS:
            return value
        value = default() if callable(default) else default
        if not (skip_nil and value is None):
            self.set(key, value)
        return value

    def increment(self, key: str | bytes, by: int = 1) -> int:
        def add(doc: Document) -> tuple[bool, int]:
            old = self._value(doc, strict=True)
            value = (0 if old is _MISS else int(old)) + by
            self._store_value(doc, key, self.coder.dumps(value))
            return True, value

        with self._publish_slot():
            result = self._change(self._key(key), add)
        if self.auto_expire:
            self.expiry.maybe_trigger()
        return result

    def decrement(self, key: str | bytes, by: int = 1) -> int:
        return self.increment(key, -by)

    def delete(self, key: str | bytes) -> bool:
        path = self._key(key)
        _, tag = self._read(path)
        return tag is not None and self._remove(path, tag)

    def _snapshot(
        self, keys: Iterable[str | bytes], *, strict: bool = True
    ) -> tuple[dict[str | bytes, Document], datetime]:
        paths = {k: self._key(k) for k in keys}
        unavailable: set[str] = set()

        def collect() -> dict[str | bytes, Document]:
            result = {}
            for key, path in paths.items():
                if path in unavailable:
                    continue
                try:
                    result[key] = self._validated(path)
                except ObjectConflict:
                    raise
                except Exception as exc:
                    if strict:
                        raise
                    self.on_error(exc)
                    unavailable.add(path)
            return result

        def epochs(shards: set[str]) -> dict[str, str | None]:
            return {path: self._read(path)[1] for path in shards}

        first = collect()
        if len(paths) < 2:
            return first, now_utc()
        for _ in range(16):
            # Empty keys have no revision. Bracket two reads with delete epochs
            # so a create/delete cycle cannot masquerade as an unchanged miss.
            missing = {self._delete_epoch(paths[k]) for k, doc in first.items() if not doc}
            if missing:
                before = epochs(missing)
                first = collect()
                if any(
                    not doc and self._delete_epoch(paths[k]) not in missing
                    for k, doc in first.items()
                ):
                    continue
            instant = now_utc()
            second = collect()
            stable = all(
                first[k].get("revision") == doc.get("revision") for k, doc in second.items()
            )
            if stable and (not missing or before == epochs(missing)):
                return second, instant
            first = second
        raise ObjectConflict("cache snapshot remained busy")

    def get_multi(self, keys: Iterable[str | bytes]) -> dict[Any, Any]:
        names = list(dict.fromkeys(keys))
        result: dict[Any, Any] = dict.fromkeys(names)
        try:
            snapshot, instant = self._snapshot(names, strict=False)
        except ObjectConflict:
            raise
        except Exception as exc:
            self.on_error(exc)
            return result
        for key, doc in snapshot.items():
            try:
                value = self._value(doc, at=instant)
                if value is not _MISS:
                    result[key] = value
            except Exception as exc:
                self.on_error(exc)
        return result

    def set_multi(self, mapping: Mapping[str | bytes, Any]) -> None:
        if not mapping:
            return
        with self._publish_slot():
            entries: dict[str, Document] = {}
            for key, value in mapping.items():
                doc: Document = {}
                self._store_value(doc, key, self.coder.dumps(value))
                entries[self._key(key)] = doc
            count = self._batch(entries)
        if self.auto_expire:
            self.expiry.maybe_trigger(count)

    def fetch_multi(
        self, keys: Iterable[str | bytes], default: Callable[[Any], Any]
    ) -> dict[Any, Any]:
        result = {}
        missing = {}
        try:
            snapshot, instant = self._snapshot(keys)
        except Exception as exc:
            self.on_error(exc)
            raise
        for key, doc in snapshot.items():
            try:
                value = self._value(doc, strict=True, at=instant)
            except Exception as exc:
                self.on_error(exc)
                raise
            if value is _MISS:
                value = missing[key] = default(key)
            result[key] = value
        self.set_multi(missing)
        return result

    def delete_multi(self, keys: Iterable[str | bytes]) -> int:
        return self._batch({self._key(key): {} for key in keys})

    def _matching(self, cursor: str, prefix: str, pattern: str) -> Iterator[tuple[str, Document]]:
        """Validate cached names against LIST ETags. Never index a pending batch."""
        after = self.root + cursor if cursor else ""
        for key, tag in self.store.iter_objects(self.root + prefix, after=after):
            cached = self._names.get(key)
            if (
                tag
                and cached
                and cached[0] == tag
                and (cached[1] is None or not fnmatch.fnmatchcase(cached[1], pattern))
            ):
                continue
            doc, actual = self._read_metadata(key)
            name = self._name(doc)
            if actual and len(self._names) < 10000:
                self._names[key] = (actual, name)
            if name is not None and fnmatch.fnmatchcase(name, pattern):
                yield key, doc

    def _name(self, doc: Document) -> str | None:
        if self.searchable_keys and "key_name" in doc:
            return b64decode(doc["key_name"]).decode("utf-8", "replace")
        return None

    def inspect_page(
        self,
        cursor: str = "",
        limit: int = 25,
        *,
        min_byte_size: int | None = None,
        max_byte_size: int | None = None,
        created_before: datetime | None = None,
        created_after: datetime | None = None,
        key_prefix: str = "",
        pattern: str = "",
    ) -> Document:
        """Filter one directory page without disclosing keys or decoding values."""
        if pattern and not self.searchable_keys:
            raise ValueError("enable searchable_keys to filter by name")
        if pattern:
            import re

            if (
                not 1 <= limit <= 100
                or not re.fullmatch("[a-f0-9]{0,64}", key_prefix)
                or (
                    cursor
                    and (
                        not cursor.startswith(key_prefix)
                        or not re.fullmatch("[a-f0-9]{64}", cursor)
                    )
                )
            ):
                raise ValueError("invalid cursor, hash prefix or page size")
            entries = self._matching(cursor, key_prefix, pattern)
            following = ""
        else:
            keys, following = self._directory(cursor, limit, prefix=key_prefix)
            entries = ((key, self._validated(key)) for key in keys)
        rows = []
        for key, doc in entries:
            label = key.removeprefix(self.root)
            if not doc:
                continue
            name = self._name(doc)
            size = int(doc.get("byte_size", len(doc["value"])))
            created = datetime.fromisoformat(doc["created"])
            if (
                (min_byte_size is not None and size < min_byte_size)
                or (max_byte_size is not None and size >= max_byte_size)
                or (created_before is not None and created >= created_before)
                or (created_after is not None and created < created_after)
            ):
                continue
            if len(rows) == limit:
                following = rows[-1]["key"]
                break
            rows.append(
                {
                    "key": label,
                    **({"name": name} if self.searchable_keys else {}),
                    "created": doc["created"],
                    "state": "live" if self._live(doc) else "expired",
                    "encoded_bytes": len(doc["value"]),
                    "byte_size": size,
                }
            )
        return {"rows": rows, "next": following}

    def _sweep(self, expired_only: bool) -> int:
        removed = 0
        for path in self.store.iter_keys(self.root):
            doc, tag = self._maintenance_entry(path) if expired_only else self._read(path)
            if tag and (not expired_only or not self._live(doc)):
                removed += self._remove(path, tag)
        return removed

    def expire(self) -> int:
        """Scan this cache and conditionally remove expired entries."""
        return self._sweep(True)

    def clear(self) -> int:
        return self._sweep(False)
