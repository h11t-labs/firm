"""Shared expiring permits for S3 workers in one bucket and prefix."""

from __future__ import annotations

from datetime import datetime, timedelta
from uuid import uuid4

from .._core.clock import now_utc
from .._core.s3.objects import ObjectConflict
from .._core.s3.state import Document, Documents


class Groups(Documents):
    def _permit(
        self,
        group: str,
        token: str,
        limit: int,
        deadline: datetime | None,
        *,
        renew: bool = False,
        reservation: str = "",
    ) -> bool:
        if not group:
            return True

        def edit(doc: Document) -> tuple[bool, bool]:
            now = now_utc().isoformat()
            owners = {k: v for k, v in doc.get("owners", {}).items() if v > now}
            if deadline is None:
                if token not in owners:
                    return False, False
                del owners[token]
            else:
                if reservation:
                    owners.pop(reservation, None)
                if renew and token not in owners:
                    raise ObjectConflict("S3 concurrency permit expired")
                if owners and doc["limit"] != limit:
                    raise ValueError("inconsistent concurrency limit for shared group")
                if token not in owners and len(owners) >= limit:
                    return False, False
                owners[token] = deadline.isoformat()
                doc["limit"] = limit
            doc["owners"] = owners
            return True, True

        return self._change(self.store.prefix + "groups/v1/" + group, edit)

    def _reserve(self, row: Document) -> bool:
        """Reserve immediate work. Delayed jobs compete when they become due."""
        now = now_utc()
        if not row.get("group") or datetime.fromisoformat(row["due"]) > now:
            return True
        token = uuid4().hex
        deadline = now + timedelta(seconds=row["duration"])
        if self._permit(row["group"], token, row["limit"], deadline):
            row["reservation"] = token
            return True
        return row["conflict"] == "block"

    def _unreserve(self, row: Document) -> None:
        if token := row.get("reservation"):
            self._permit(row["group"], token, row["limit"], None)
