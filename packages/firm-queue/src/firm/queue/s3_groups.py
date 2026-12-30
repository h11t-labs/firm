"""Shared expiring permits for S3 workers in one bucket and prefix."""

from __future__ import annotations

from datetime import datetime, timedelta
from uuid import uuid4

from .._core.clock import now_utc
from .._core.s3.objects import ObjectConflict
from .._core.s3.state import Document, Paged


class Groups(Paged):
    key: str

    def _published_tokens(self, queue: str) -> set[str]:
        """Only consult queue pages when a provisional reservation has expired."""
        return {
            row["reservation"]
            for page, _ in self._pages(self.root + queue)
            for row in self._read(page)[0].get("jobs", {}).values()
            if "reservation" in row and not row["failed"] and "result" not in row
        }

    def _promote(
        self, doc: Document, now: datetime, *, published: dict[str, set[str]] | None = None
    ) -> dict[str, str]:
        """Hand free capacity to pending reservations by priority then insertion order."""
        waiting = doc.setdefault("waiting", {})
        owners = doc.setdefault("owners", {})
        tickets = doc.setdefault("tickets", {})
        if published is None:
            published = {}
        stamp = now.isoformat()
        # A publisher can die after reserving but before writing its page.
        # Give both waiting and ready reservations a bounded provisional life.
        for token, (queue, until, duration) in list(tickets.items()):
            if until > stamp:
                continue
            if queue not in published:
                published[queue] = self._published_tokens(queue)
            if token not in published[queue]:
                waiting.pop(token, None)
                owners.pop(token, None)
                del tickets[token]
                continue
            expires = (now + timedelta(seconds=duration)).isoformat()
            tickets[token][1] = expires
            if token in owners:
                owners[token] = expires
        owners = {k: v for k, v in owners.items() if v > stamp}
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
        duration: float | None = None,
        reservation: str = "",
    ) -> bool:
        if not group:
            return True

        def edit(doc: Document) -> tuple[bool, bool]:
            now = now_utc()
            tickets = doc.setdefault("tickets", {})
            waiting = doc.setdefault("waiting", {})
            if deadline is None:
                owners = doc.get("owners", {})
                if token not in owners and token not in waiting:
                    return False, False
                owners.pop(token, None)
                tickets.pop(token, None)
                waiting.pop(token, None)
                self._promote(doc, now)
                return True, True
            pending = len(waiting)
            owners = self._promote(doc, now)
            if renew and token not in owners:
                raise ObjectConflict("S3 concurrency permit expired")
            if owners and doc["limit"] != limit:
                raise ValueError("inconsistent concurrency limit for shared group")
            if reservation in owners:
                owners.pop(reservation)
                tickets.pop(reservation, None)
            if token not in owners and len(owners) >= limit:
                if wait_priority is None:
                    # Persist promotions even on a lost race, including legacy waiters.
                    return pending != len(waiting), False
                waiting[token] = [wait_priority, duration]
            else:
                owners[token] = deadline.isoformat()
                doc["limit"] = limit
            if duration is not None:
                tickets[token] = [self.key.removeprefix(self.root), deadline.isoformat(), duration]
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
        if self._permit(
            row["group"],
            token,
            row["limit"],
            deadline,
            wait_priority=priority,
            duration=row["duration"],
        ):
            return True
        del row["reservation"]
        return False

    def _unreserve(self, row: Document) -> None:
        if token := row.get("reservation"):
            self._permit(row["group"], token, row["limit"], None)


class AdmissionView:
    """One scan's permit snapshot. Only the conditional permit write grants a lease."""

    def __init__(self, queue: Groups, now: datetime, *, claiming: bool = False) -> None:
        self.queue = queue
        self.now = now
        self.claiming = claiming
        self.owners: dict[str, dict[str, str]] = {}
        # Share expiry reconciliation only within this read pass. Permit
        # writes and page retries must independently check publication.
        self.published: dict[str, set[str]] = {}
        self.revisions: dict[str, str] = {}
        self.previous: AdmissionView | None = None
        self.ranks: dict[str, int] = {}
        self.pending: dict[str, list[tuple[int, int, str, str]]] | None = None

    def recheck(self, page: str, doc: Document) -> AdmissionView:
        """Only reuse ranks for the exact page revision that supplied them."""
        current = AdmissionView(self.queue, self.now)
        # A late scheduled publication can change priority without a permit
        # write. A CAS retry must rank that new page before removing anything.
        if page in self.revisions and self.revisions[page] == doc.get("revision"):
            current.previous = self
        return current

    def _owners(self, group: str) -> dict[str, str]:
        if group not in self.owners:
            doc = self.queue._read(self.queue.store.prefix + "groups/v1/" + group)[0]
            self.owners[group] = self.queue._promote(
                doc, now_utc() if self.claiming else self.now, published=self.published
            )
        return self.owners[group]

    def eligible(self, row: Document) -> bool:
        owners = self._owners(row["group"])
        if row.get("reservation") in owners:
            return True
        free = row["limit"] - len(owners)
        if free <= 0 or self.claiming:
            return free > 0
        # A claim selects one winner itself. Read-only views and clear must
        # project each free slot only once, independently of page/filter order.
        group = row["group"]
        # A concurrent claim consumes a slot and removes a contender. Counting
        # it in the old ranking as well would spare a still-ready job.
        if self.previous is not None and owners == self.previous.owners.get(group):
            return self.previous.ranks.get(row["payload"], free) < free
        if self.pending is None:
            self.pending = self._due_jobs()
        if group in self.pending:
            ordered = sorted(self.pending.pop(group))
            unreserved = (key for _, _, key, token in ordered if token not in owners)
            self.ranks.update((key, rank) for rank, key in enumerate(unreserved))
        return self.ranks.get(row["payload"], free) < free

    def _due_jobs(self) -> dict[str, list[tuple[int, int, str, str]]]:
        pending: dict[str, list[tuple[int, int, str, str]]] = {}
        for page, _ in self.queue._pages(self.queue.key):
            doc = self.queue._read(page)[0]
            if "revision" in doc:
                self.revisions[page] = doc["revision"]
            for ident, row in doc.get("jobs", {}).items():
                group = row.get("group")
                if (
                    not group
                    or row["conflict"] != "block"
                    or row["failed"]
                    or "result" in row
                    or datetime.fromisoformat(row["due"]) > self.now
                ):
                    continue
                pending.setdefault(group, []).append(
                    (row["priority"], int(ident), row["payload"], row.get("reservation", ""))
                )
        return pending
