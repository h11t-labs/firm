"""Shared expiring permits for S3 workers in one bucket and prefix."""

from __future__ import annotations

from datetime import datetime, timedelta
from uuid import uuid4

from .._core.clock import now_utc
from .._core.s3.objects import ObjectConflict
from .._core.s3.state import Document, Documents


class Groups(Documents):
    @staticmethod
    def _promote(doc: Document, now: datetime) -> dict[str, str]:
        """Hand free capacity to pending reservations by priority then insertion order."""
        owners = {k: v for k, v in doc.get("owners", {}).items() if v > now.isoformat()}
        waiting = doc.get("waiting", {})
        free = doc.get("limit", 0) - len(owners)
        if waiting and free > 0:
            for token in sorted(waiting, key=lambda k: waiting[k][0])[:free]:
                _, seconds = waiting.pop(token)
                owners[token] = (now + timedelta(seconds=seconds)).isoformat()
        doc["owners"] = owners
        return owners

    def _permit(
        self,
        group: str,
        token: str,
        limit: int,
        deadline: datetime | None,
        *,
        renew: bool = False,
        wait_priority: int | None = None,
        reservation: str = "",
    ) -> bool:
        if not group:
            return True

        def edit(doc: Document) -> tuple[bool, bool]:
            now = now_utc()
            waiting = doc.setdefault("waiting", {})
            if deadline is None:
                owners = doc.get("owners", {})
                if token not in owners and token not in waiting:
                    return False, False
                owners.pop(token, None)
                waiting.pop(token, None)
                self._promote(doc, now)
                return True, True
            owners = self._promote(doc, now)
            if renew and token not in owners:
                raise ObjectConflict("S3 concurrency permit expired")
            if owners and doc["limit"] != limit:
                raise ValueError("inconsistent concurrency limit for shared group")
            if reservation:
                owners.pop(reservation, None)
            if token not in owners and len(owners) >= limit:
                if wait_priority is None:
                    return False, False
                waiting[token] = [wait_priority, max(0.001, (deadline - now).total_seconds())]
            else:
                owners[token] = deadline.isoformat()
                doc["limit"] = limit
            return True, True

        return self._change(self.store.prefix + "groups/v1/" + group, edit)

    def _reserve(self, row: Document) -> bool:
        """Reserve immediate work. Delayed jobs compete when they become due."""
        now = now_utc()
        if not row.get("group") or datetime.fromisoformat(row["due"]) > now:
            return True
        token = uuid4().hex
        deadline = now + timedelta(seconds=row["duration"])
        priority = row["priority"] if row["conflict"] == "block" else None
        # Remember the token before the request so even a lost reservation
        # response can be rolled back while the page is still unpublished.
        row["reservation"] = token
        if self._permit(row["group"], token, row["limit"], deadline, wait_priority=priority):
            return True
        del row["reservation"]
        return False

    def _unreserve(self, row: Document) -> None:
        if token := row.get("reservation"):
            self._permit(row["group"], token, row["limit"], None)
