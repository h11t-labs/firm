"""Nonblocking, per-adapter S3 producer admission. No pending writes live here."""

from collections.abc import Generator
from contextlib import contextmanager
from threading import Lock


class Publisher:
    def __init__(self, max_publishers: int | None) -> None:
        if max_publishers is not None and (type(max_publishers) is not int or max_publishers < 1):
            raise ValueError("max_publishers must be a positive integer")
        self.max_publishers = max_publishers
        self._publishing = 0
        self._rejected = 0
        self._admission = Lock()

    def publisher_status(self) -> dict[str, int | None]:
        """Local counters for this instance, independent of stored backlog."""
        with self._admission:
            return {
                "active": self._publishing,
                "limit": self.max_publishers,
                "rejected": self._rejected,
            }

    @contextmanager
    def _publish_slot(self) -> Generator[None]:
        with self._admission:
            if self.max_publishers is not None and self._publishing >= self.max_publishers:
                self._rejected += 1
                raise BlockingIOError("S3 publisher limit reached before submission")
            self._publishing += 1
        try:
            yield
        finally:
            with self._admission:
                self._publishing -= 1
