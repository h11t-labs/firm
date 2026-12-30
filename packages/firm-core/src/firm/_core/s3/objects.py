"""Bounded S3 operations with conditional writes and version-aware receipts."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit, urlunsplit

MAX_OBJECT_BYTES = 16 * 1024 * 1024


def _endpoint_identity(url: str) -> str:
    """Normalize equivalent HTTP origins while preserving endpoint path routing."""
    parts = urlsplit(url)
    if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username is not None:
        return url
    host = parts.hostname
    if ":" in host:
        host = f"[{host}]"
    if parts.port is not None and parts.port != (443 if parts.scheme == "https" else 80):
        host += f":{parts.port}"
    return urlunsplit(
        (parts.scheme, host, parts.path.removesuffix("/"), parts.query, parts.fragment)
    )


class DeleteRejected(RuntimeError):
    """S3 returned per-key errors in a successful HTTP response."""

    def __init__(self, errors: list[dict[str, Any]]) -> None:
        self.errors = errors
        super().__init__(f"S3 refused to delete {len(errors)} object(s): {errors[0]}")


class ObjectConflict(ValueError):
    """The immutable key already contains different bytes."""


class ObjectUnavailable(RuntimeError):
    """The object exists but is not currently retrievable (for example Glacier)."""


class UnknownWriteOutcome(RuntimeError):
    """A write could not be reconciled; retry the same key and bytes."""


@dataclass(frozen=True)
class Receipt:
    """A version-aware locator and digest; safe to persist as JSON."""

    key: str
    sha256: str
    version_id: str | None = None


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def error_code(exc: Exception) -> str:
    return str(getattr(exc, "response", {}).get("Error", {}).get("Code", ""))


class ObjectStore:
    """Use an existing bucket. No provisioning, deletion, or credential persistence."""

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str,
        region: str | None = None,
        endpoint_url: str | None = None,
        client: Any = None,
        total_attempts: int = 3,
    ) -> None:
        if not bucket or not prefix.strip("/") or ".." in prefix.split("/"):
            raise ValueError("bucket and a nonempty, safe prefix are required")
        self.bucket = bucket
        self.prefix = prefix.strip("/") + "/"
        self._single_attempt = total_attempts == 1
        self._owns_client = client is None
        if client is None:
            try:
                import boto3
                from botocore.config import Config
            except ImportError as exc:
                raise ImportError('Install "firm-core[s3]" to use S3 storage') from exc
            client = boto3.client(
                "s3",
                region_name=region,
                endpoint_url=endpoint_url,
                config=Config(
                    connect_timeout=5,
                    read_timeout=15,
                    retries={"mode": "standard", "total_max_attempts": total_attempts},
                    # Maintenance reads fan out over a bounded thread pool.
                    max_pool_connections=32,
                ),
            )
        self.client = client
        self.endpoint_url = _endpoint_identity(
            endpoint_url or str(getattr(getattr(client, "meta", None), "endpoint_url", "injected"))
        )

    @property
    def identity(self) -> str:
        """Bind persisted cursors to this destination."""
        return f"{self.endpoint_url}|{self.bucket}|{self.prefix}"

    def _check_key(self, key: str) -> None:
        if not key.startswith(self.prefix) or ".." in key.split("/"):
            raise ValueError("object key is outside the configured prefix")

    def read(self, key: str, *, version_id: str | None = None) -> tuple[bytes, str | None]:
        self._check_key(key)
        kwargs: dict[str, Any] = {"Bucket": self.bucket, "Key": key}
        if version_id is not None:
            kwargs["VersionId"] = version_id
        try:
            response = self.client.get_object(**kwargs)
        except Exception as exc:
            if error_code(exc) in {"NoSuchKey", "NoSuchVersion", "404"}:
                raise FileNotFoundError(key) from exc
            if error_code(exc) == "InvalidObjectState":
                raise ObjectUnavailable("Restore the archived object before reading it") from exc
            raise
        body = response["Body"]
        try:
            data = body.read(MAX_OBJECT_BYTES + 1)
        finally:
            body.close()
        if len(data) > MAX_OBJECT_BYTES:
            raise ValueError("object exceeds the size limit")
        return data, response.get("VersionId")

    def verify(self, receipt: Receipt) -> bytes:
        data, _ = self.read(receipt.key, version_id=receipt.version_id)
        if digest(data) != receipt.sha256:
            raise ObjectConflict("object digest does not match receipt")
        return data

    def put(self, key: str, data: bytes, *, content_type: str = "application/json") -> Receipt:
        self._check_key(key)
        if len(data) > MAX_OBJECT_BYTES:
            raise ValueError("object exceeds the size limit")
        try:
            result = self.client.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=data,
                IfNoneMatch="*",
                ContentType=content_type,
            )
            return Receipt(key, digest(data), result.get("VersionId"))
        except Exception as exc:
            code = error_code(exc)
            if code in {
                "AccessDenied",
                "InvalidAccessKeyId",
                "SignatureDoesNotMatch",
                "NoSuchBucket",
                "InvalidRequest",
                "NotImplemented",
            }:
                raise
            try:
                previous, version = self.read(key)
            except Exception as read_exc:
                raise UnknownWriteOutcome(f"Unable to reconcile write to {key}") from read_exc
            if previous != data:
                raise ObjectConflict(f"Different content already exists at {key}") from exc
            return Receipt(key, digest(data), version)

    def list_keys(
        self, prefix: str, *, after: str = "", limit: int = 100
    ) -> tuple[list[str], bool]:
        objects, exhausted = self._list(prefix, after=after, limit=limit)
        return [key for key, _, _ in objects], exhausted

    def _list(
        self, prefix: str, *, after: str = "", limit: int = 100
    ) -> tuple[list[tuple[str, str | None, int | None]], bool]:
        self._check_key(prefix)
        if after and not after.startswith(prefix):
            raise ValueError("cursor is outside the requested prefix")
        result = self.client.list_objects_v2(
            Bucket=self.bucket,
            Prefix=prefix,
            StartAfter=after,
            MaxKeys=min(limit, 1000),
        )
        objects = [
            (entry["Key"], entry.get("ETag"), entry.get("Size"))
            for entry in result.get("Contents", [])
        ]
        keys = [key for key, _, _ in objects]
        if any(not k.startswith(prefix) or k <= after for k in keys) or keys != sorted(keys):
            raise ValueError("provider returned unsupported LIST ordering")
        if not keys and result.get("IsTruncated"):
            raise ValueError("provider returned an empty truncated page")
        return objects, not result.get("IsTruncated", False)

    def iter_keys(self, prefix: str, *, after: str = "", page: int = 1000) -> Iterator[str]:
        """Every key under ``prefix`` after ``after``, ascending, one LIST per ``page`` keys."""
        for key, _ in self.iter_objects(prefix, after=after, page=page):
            yield key

    def iter_objects(
        self, prefix: str, *, after: str = "", page: int = 1000, skip_empty: bool = False
    ) -> Iterator[tuple[str, str | None]]:
        """Yield keys and opaque ETags. Providers without ETags cannot validate cached data."""
        while True:
            objects, exhausted = self._list(prefix, after=after, limit=page)
            for key, tag, size in objects:
                if not skip_empty or size != 0:
                    yield key, tag
            if exhausted:
                return
            after = objects[-1][0]

    def read_tagged(
        self, key: str, *, cached: tuple[bytes, str] | None = None
    ) -> tuple[bytes, str] | None:
        """Revalidate optional immutable bytes with the server on every read."""
        self._check_key(key)
        return self._get_tagged(key, cached[1] if cached else None, cached)

    def read_changed(self, key: str, etag: str | None) -> tuple[bytes, str] | None:
        """Return a body only for an existing, changed object."""
        self._check_key(key)
        return self._get_tagged(key, etag, None)

    def _get_tagged(
        self, key: str, etag: str | None, unchanged: tuple[bytes, str] | None
    ) -> tuple[bytes, str] | None:
        condition = {"IfNoneMatch": etag} if etag else {}
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key, **condition)
        except Exception as exc:
            if etag and error_code(exc) in {"NotModified", "304"}:
                return unchanged
            if error_code(exc) in {"NoSuchKey", "404"}:
                return None
            raise
        body = response["Body"]
        try:
            data = body.read(MAX_OBJECT_BYTES + 1)
        finally:
            body.close()
        if len(data) > MAX_OBJECT_BYTES:
            raise ValueError("object exceeds the size limit")
        return data, str(response["ETag"])

    def swap(self, key: str, data: bytes, *, etag: str | None) -> bool:
        """Compare-and-swap one small mutable object: create it when ``etag`` is ``None``
        (``If-None-Match: *``), else replace it only while its ETag still matches
        (``If-Match``). Returns ``False`` when another writer got there first."""
        self._check_key(key)
        if len(data) > MAX_OBJECT_BYTES:
            raise ValueError("object exceeds the size limit")
        condition = {"IfNoneMatch": "*"} if etag is None else {"IfMatch": etag}
        try:
            self.client.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=data,
                ContentType="application/json",
                **condition,
            )
        except Exception as exc:
            if error_code(exc) in {"PreconditionFailed", "ConditionalRequestConflict", "412"}:
                metadata = getattr(exc, "response", {}).get("ResponseMetadata", {})
                if self._single_attempt and metadata.get("RetryAttempts", 0):
                    saved = self.read_tagged(key)
                    if data and saved is not None and saved[0] == data:
                        return True
                    raise UnknownWriteOutcome(f"Ambiguous conditional write to {key}") from exc
                return False
            raise
        return True

    def ensure_marker(self, key: str) -> None:
        """A 409 from a competing request alone does not establish existence."""
        for _ in range(5):
            if self.swap(key, b"", etag=None) or self.exists(key):
                return
        raise ObjectConflict(f"could not confirm marker {key}")

    def exists(self, key: str) -> bool:
        self._check_key(key)
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
        except Exception as exc:
            if error_code(exc) in {"NoSuchKey", "404", "NotFound"}:
                return False
            raise
        return True

    def delete_if_match(self, key: str, etag: str) -> None:
        """A stalled lease owner must never remove its successor's intent."""
        self._check_key(key)
        self.client.delete_object(Bucket=self.bucket, Key=key, IfMatch=etag)

    def delete_keys(self, keys: Iterable[str]) -> None:
        """Delete objects (a delete marker in a versioned bucket), 1,000 per request."""
        batch: list[str] = []
        for key in keys:
            self._check_key(key)
            batch.append(key)
            if len(batch) == 1000:
                self._delete_batch(batch)
                batch = []
        if batch:
            self._delete_batch(batch)

    def _delete_batch(self, keys: list[str]) -> None:
        result = self.client.delete_objects(
            Bucket=self.bucket, Delete={"Objects": [{"Key": key} for key in keys], "Quiet": True}
        )
        errors = result.get("Errors") or []
        if errors:
            raise DeleteRejected(errors)

    def close(self) -> None:
        if self._owns_client:
            self.client.close()
