"""Experimental packed S3 slots. No production log, seal or retention API."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from typing import Any

from firm._core.s3.objects import MAX_OBJECT_BYTES, ObjectConflict, ObjectStore, digest
from firm.audit import PreparedEvent
from firm.audit.event_format import canonical
from firm.audit.prepared import decode_prepared

_LAST = 10**20 - 1


class Packed:
    """One conditional PUT per physical group after immutable entry reservations."""

    def __init__(self, store: ObjectStore):
        self.store = store
        self.root = store.prefix + "experiments/packed/"
        self.slots = self.root + "slots/"

    def _key(self, number: int) -> str:
        return self.slots + f"{_LAST - number:020d}"

    def _latest(self) -> int:
        keys, _ = self.store.list_keys(self.slots, limit=1)
        return _LAST - int(keys[0].removeprefix(self.slots)) if keys else 0

    def _read(self, number: int) -> tuple[dict[str, Any], str]:
        current = self.store.read_tagged(self._key(number))
        if current is None:
            raise ObjectConflict("missing packed slot")
        slot = json.loads(current[0])
        if slot["number"] != number or slot["first"] < 1 or not 1 <= len(slot["rows"]) <= 256:
            raise ObjectConflict("invalid packed coordinates")
        for entry, sha, body in slot["rows"]:
            if body is not None and (
                digest(body.encode()) != sha or PreparedEvent(body).entry_id != entry
            ):
                raise ObjectConflict("inconsistent packed entry")
        return slot, current[1]

    def _pin(self, entry: str, sha: str, start: int) -> int:
        key = self.root + "tickets/" + digest(entry.encode())
        try:
            self.store.put(key, canonical([start, sha]))
        except ObjectConflict:
            start, existing = json.loads(self.store.read(key)[0])
            if existing != sha:
                raise ObjectConflict("different content for packed entry") from None
        return start

    def publish(self, batch: list[PreparedEvent]) -> list[int]:
        if not 1 <= len(batch) <= 256:
            raise ValueError("invalid group size")
        rows = {
            decode_prepared(e)["entry_id"]: [e.entry_id, digest(e.body.encode()), e.body]
            for e in batch
        }
        if len(rows) != len(batch) or len(canonical(list(rows.values()))) + 128 > MAX_OBJECT_BYTES:
            raise ValueError("duplicate or oversized group")
        number = self._latest() + 1
        starts = [self._pin(entry, sha, number) for entry, sha, _ in rows.values()]
        cursor = min(starts)
        found: dict[str, int] = {}
        first = 1
        if cursor > 1:
            previous, _ = self._read(cursor - 1)
            first = previous["first"] + len(previous["rows"])
        for _ in range(64):
            latest = self._latest()
            if latest + 1 < cursor:
                raise ObjectConflict("packed tail regressed")
            while cursor <= latest:
                slot, _ = self._read(cursor)
                if slot["first"] != first:
                    raise ObjectConflict("non-contiguous packed IDs")
                for entry, sha, _body in slot["rows"]:
                    if entry in rows:
                        if rows[entry][1] != sha or entry in found:
                            raise ObjectConflict("inconsistent packed replay")
                        found[entry] = first
                    first += 1
                cursor += 1
                if len(found) == len(rows):
                    return [found[key] for key in rows]
            fresh = [row for entry, row in rows.items() if entry not in found]
            data = canonical({"number": cursor, "first": first, "rows": fresh})
            if self.store.swap(self._key(cursor), data, etag=None):
                found.update((row[0], i) for i, row in enumerate(fresh, first))
                return [found[key] for key in rows]
        raise TimeoutError("packed slot contention")

    def _locate(self, ident: int) -> int | None:
        low, high = 1, self._latest()
        while low <= high:
            middle = (low + high) // 2
            slot, _ = self._read(middle)
            if ident < slot["first"]:
                high = middle - 1
            elif ident >= slot["first"] + len(slot["rows"]):
                low = middle + 1
            else:
                return middle
        return None

    def get(self, ident: int) -> PreparedEvent | None:
        number = self._locate(ident)
        if number is None:
            return None
        slot, _ = self._read(number)
        body = slot["rows"][ident - slot["first"]][2]
        return PreparedEvent(body) if body is not None else None

    def history(self, action: str | None = None) -> Iterator[tuple[int, PreparedEvent]]:
        for number in range(self._latest(), 0, -1):
            slot, _ = self._read(number)
            for i in reversed(range(len(slot["rows"]))):
                body = slot["rows"][i][2]
                if body is not None and (action is None or json.loads(body)["action"] == action):
                    yield slot["first"] + i, PreparedEvent(body)

    def retire(self, ident: int, expected: PreparedEvent, authorize: Callable[[], None]) -> bool:
        number = self._locate(ident)
        if number is None:
            return False
        for _ in range(32):
            slot, tag = self._read(number)
            row = slot["rows"][ident - slot["first"]]
            if row[:2] != [expected.entry_id, digest(expected.body.encode())]:
                raise ObjectConflict("wrong packed victim")
            if row[2] is None:
                return False
            row[2] = None
            authorize()
            if self.store.swap(self._key(number), canonical(slot), etag=tag):
                return True
        raise TimeoutError("packed retirement contention")
