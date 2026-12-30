"""Atomic cache batches. Each participating key points at one conditional decision."""

from __future__ import annotations

import re
from collections.abc import Callable
from uuid import uuid4

from .._core.s3.objects import MAX_OBJECT_BYTES, ObjectConflict, UnknownWriteOutcome
from .._core.s3.state import Document, Documents, encode


class BatchEntries(Documents):
    on_error: Callable[[BaseException], None]

    def _manifest(self, ident: str) -> str:
        if not re.fullmatch("[0-9a-f]{32}", ident):
            raise ObjectConflict("invalid cache transaction")
        return self.store.prefix + "cache-batches/v1/" + ident

    def _delete_epoch(self, key: str) -> str:
        # Bound the metadata footprint even when keys are never reused.
        return self.store.prefix + "cache-deletes/v1/" + key[-2:]

    def _advance_epoch(self, key: str) -> None:
        # Documents._change assigns a new, non-repeating revision on each CAS.
        self._change(self._delete_epoch(key), lambda _: (True, None))

    def _remove(self, key: str, tag: str) -> bool:
        if key.startswith(self.root):
            self._advance_epoch(key)
        return super()._remove(key, tag)

    @staticmethod
    def _part(path: str, key: str, side: str) -> str:
        return path + "/" + key.rsplit("/", 1)[-1] + "-" + side

    def _stage(self, path: str, key: str, intent: Document, parts: list[str]) -> bytes:
        data = encode(intent)
        if len(data) <= MAX_OBJECT_BYTES:
            return data
        # Both values can independently fill a whole S3 object. Keep only the
        # transaction reference inline and derive immutable paths from the key.
        for side in ("before", "after"):
            if intent[side]:
                part = self._part(path, key, side)
                self.store.put(part, encode(intent[side]))
                parts.append(part)
                intent[side] = None
        return encode(intent)

    def _resolve_entry(
        self, key: str, current: tuple[bytes, str] | None, *, write: bool, maintenance: bool = False
    ) -> tuple[Document, str | None]:
        # A writer must fence an unfinished transaction before replacing its intent.
        # Readers only observe the decision, never mutating a read-only bucket.
        for _ in range(32):
            doc, tag = super()._decode(key, current)
            if "transaction" not in doc or tag is None:
                return doc, tag
            path = self._manifest(doc["transaction"])
            decision, version = super()._decode(path, self.store.read_tagged(path))
            if version is None:
                # The publisher removed the decision after compacting every intent.
                current = self.store.read_tagged(key)
                if current is not None and current[1] == tag:
                    raise ObjectConflict("missing cache transaction decision")
                continue
            state = decision["state"]
            if maintenance and state == "pending":
                # Never turn a scan into a competing writer. Revisit next pass.
                return {}, None
            if state not in ("pending", "commit", "abort"):
                raise ObjectConflict("invalid cache transaction state")
            if (
                write
                and state == "pending"
                and not self.store.swap(
                    path, encode({"revision": uuid4().hex, "state": "abort"}), etag=version
                )
            ):
                continue
            side = "after" if state == "commit" else "before"
            value = doc[side]
            if value is None:
                part = self._part(path, key, side)
                value, version = super()._decode(part, self.store.read_tagged(part))
                if version is None:
                    # A reader may still be holding the old intent after cleanup.
                    current = self.store.read_tagged(key)
                    if current is not None and current[1] == tag:
                        raise ObjectConflict("missing cache transaction value")
                    continue
            if not write:
                return value, tag
            if value:
                self.store.swap(key, encode(value), etag=tag)
            else:
                # A committed delete already advanced the epoch before publication.
                super()._remove(key, tag)
            current = self.store.read_tagged(key)
        raise ObjectConflict("cache batch remained busy")

    def _maintenance_entry(self, key: str) -> tuple[Document, str | None]:
        return self._resolve_entry(key, self.store.read_tagged(key), write=True, maintenance=True)

    def _read_metadata(self, key: str) -> tuple[Document, str | None]:
        current = self.store.read_tagged(key)
        doc, tag = super()._decode(key, current)
        if "transaction" in doc:
            # An intent's ETag does not cover its separate commit decision.
            return self._resolve_entry(key, current, write=False)[0], ""
        return doc, tag

    def _decode(self, key: str, current: tuple[bytes, str] | None) -> tuple[Document, str | None]:
        return self._resolve_entry(key, current, write=True)

    def _batch(self, entries: dict[str, Document]) -> int:
        """Write all replacements or none. An empty replacement means deletion."""
        if not entries:
            return 0
        ident = uuid4().hex
        path = self._manifest(ident)
        pending = encode({"revision": ident, "state": "pending"})
        self.store.put(path, pending)
        marker = self.store.read_tagged(path)
        if marker is None or marker[0] != pending:
            raise ObjectConflict("missing initial cache decision")
        touched: list[str] = []
        parts: list[str] = []
        affected = 0
        committed = False
        try:
            for key, replacement in sorted(entries.items()):
                old, tag = self._read(key)
                affected += bool(replacement or old)
                if replacement:
                    replacement["revision"] = uuid4().hex
                    if old:
                        replacement["inserted"] = old.get("inserted", old["created"])
                data = self._stage(
                    path,
                    key,
                    {
                        "revision": uuid4().hex,
                        "transaction": ident,
                        "before": old,
                        "after": replacement,
                    },
                    parts,
                )
                touched.append(key)
                if not self.store.swap(key, data, etag=tag):
                    raise ObjectConflict("concurrent cache write during batch")
                if old and not replacement:
                    # The decision can expose a miss before physical cleanup.
                    self._advance_epoch(key)
            decision = encode({"revision": ident, "state": "commit"})
            try:
                committed = self.store.swap(path, decision, etag=marker[1])
            except Exception as exc:
                try:
                    saved = self.store.read_tagged(path)
                except Exception:
                    raise UnknownWriteOutcome("cache batch decision unavailable") from exc
                if saved is None or saved[0] != decision:
                    raise
                committed = True
            if not committed:
                saved = self.store.read_tagged(path)
                if saved is None or saved[0] != decision:
                    raise ObjectConflict("cache batch aborted by another writer")
                committed = True
            return affected
        finally:
            # Compaction is optional after the decision. Never rollback a committed
            # batch, including when the acknowledgement was lost.
            try:
                if not committed:
                    self.store.swap(
                        path, encode({"revision": ident, "state": "abort"}), etag=marker[1]
                    )
                for key in touched:
                    current = self.store.read_tagged(key)
                    doc, tag = super()._decode(key, current)
                    if doc.get("transaction") == ident and tag:
                        self._resolve_entry(key, current, write=True)
                final = self.store.read_tagged(path)
                if committed and final:
                    self._remove(path, final[1])
                    if parts:
                        self.store.delete_keys(parts)
            except Exception as exc:
                self.on_error(exc)
