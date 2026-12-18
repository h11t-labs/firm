"""Audit defaults and compatibility imports for the shared object store."""

from typing import Any

from .._core.s3.objects import (
    MAX_OBJECT_BYTES,
    ObjectConflict,
    ObjectUnavailable,
    Receipt,
    UnknownWriteOutcome,
    digest,
    error_code,
)
from .._core.s3.objects import (
    ObjectStore as BaseObjectStore,
)

__all__ = [
    "MAX_OBJECT_BYTES",
    "ObjectConflict",
    "ObjectStore",
    "ObjectUnavailable",
    "Receipt",
    "UnknownWriteOutcome",
    "digest",
    "error_code",
]


class ObjectStore(BaseObjectStore):
    """Use the audit prefix for standalone archives by default."""

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str = "firm-audit",
        region: str | None = None,
        endpoint_url: str | None = None,
        client: Any = None,
    ) -> None:
        super().__init__(
            bucket, prefix=prefix, region=region, endpoint_url=endpoint_url, client=client
        )
