"""Shared resources for a maintenance pass."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ...._core.s3.lease import Lease

if TYPE_CHECKING:
    from .store import S3Storage


class Scope:
    """One maintenance scope (or an unlocked read) over the stream's objects."""

    sql = False

    def __init__(self, storage: S3Storage, lease: Lease | None) -> None:
        self.storage = storage
        self.store = storage.store
        self.layout = storage.layout
        self.lease = lease
        self._expired_rows: dict[int, dict[str, Any]] = {}

    def _guard(self) -> None:
        if self.lease is None:
            raise RuntimeError("maintenance write requires a lease")
        self.lease.renew(force=True)

    def _renew(self) -> None:
        if self.lease is not None:
            self.lease.renew()
