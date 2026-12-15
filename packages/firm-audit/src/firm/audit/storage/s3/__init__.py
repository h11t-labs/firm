"""S3 audit storage with indexed pages, leases and an optional SQL outbox."""

from .store import S3Storage

__all__ = ["S3Storage"]
