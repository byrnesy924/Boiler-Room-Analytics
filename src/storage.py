"""Object storage behind one small interface (ports and adapters).

``Storage`` is the port: what the publish logic needs from "a bucket". ``LocalStorage`` (a
folder, for development and tests) and ``S3Storage`` (a real bucket) are the adapters; both pass
the same tests (``tests/test_storage.py``), so code written against the port behaves the same on
either. ``Cdn`` is the same idea for cache invalidation.

S3 has no folders: a bucket maps **keys** (strings like ``graph/v1/x.json``) to bytes plus
metadata. Keys here are always ``/``-separated, never start with ``/``, and never contain ``..``.
"""

import os
import time
from pathlib import Path
from typing import Protocol

import boto3


def check_key(key: str) -> str:
    """Reject keys that would behave differently on disk and in S3 (or escape the folder)."""
    parts = key.split("/")
    if not key or key.startswith("/") or "\\" in key or any(p in ("", ".", "..") for p in parts):
        raise ValueError(f"Invalid storage key: {key!r}")
    return key


class Storage(Protocol):
    def put(
        self, key: str, data: bytes, *, content_type: str, cache_control: str | None = None
    ) -> None:
        """Create or replace the object at ``key``."""

    def get(self, key: str) -> bytes | None:
        """The object's bytes, or None if there is no object at ``key``."""

    def list(self, prefix: str = "") -> list[str]:
        """Keys starting with ``prefix``, sorted."""

    def delete(self, key: str) -> None:
        """Remove the object; no error if it doesn't exist."""


class LocalStorage:
    """A folder standing in for a bucket. Writes are atomic (temp file, then rename), like an
    S3 PUT: a reader never sees half an object. Content type and cache control have no meaning
    on disk; the last values per key are kept in ``metadata`` so tests can check them."""

    def __init__(self, root: Path):
        self.root = Path(root)
        self.metadata: dict[str, dict] = {}

    def _path(self, key: str) -> Path:
        return self.root / check_key(key)

    def put(
        self, key: str, data: bytes, *, content_type: str, cache_control: str | None = None
    ) -> None:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
        tmp.write_bytes(data)
        tmp.replace(path)
        self.metadata[key] = {"content_type": content_type, "cache_control": cache_control}

    def get(self, key: str) -> bytes | None:
        path = self._path(key)
        return path.read_bytes() if path.is_file() else None

    def list(self, prefix: str = "") -> list[str]:
        if not self.root.is_dir():
            return []
        keys = (p.relative_to(self.root).as_posix() for p in self.root.rglob("*") if p.is_file())
        return sorted(k for k in keys if k.startswith(prefix) and not k.endswith(".tmp"))

    def delete(self, key: str) -> None:
        self._path(key).unlink(missing_ok=True)
        self.metadata.pop(key, None)


class S3Storage:
    """One S3 bucket. Credentials come from the environment (SSO profile locally, the OIDC
    role in CI), never from code."""

    def __init__(self, bucket: str, client=None):
        self.bucket = bucket
        self.client = client or boto3.client("s3")

    def put(
        self, key: str, data: bytes, *, content_type: str, cache_control: str | None = None
    ) -> None:
        extra = {"CacheControl": cache_control} if cache_control else {}
        self.client.put_object(
            Bucket=self.bucket, Key=check_key(key), Body=data, ContentType=content_type, **extra
        )

    def get(self, key: str) -> bytes | None:
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=check_key(key))
        except self.client.exceptions.NoSuchKey:
            return None
        return response["Body"].read()

    def list(self, prefix: str = "") -> list[str]:
        paginator = self.client.get_paginator("list_objects_v2")  # 1,000 keys per page
        pages = paginator.paginate(Bucket=self.bucket, Prefix=prefix)
        return sorted(obj["Key"] for page in pages for obj in page.get("Contents", []))

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=check_key(key))  # idempotent in S3


class Cdn(Protocol):
    def invalidate(self, paths: list[str]) -> None:
        """Tell the CDN to drop its cached copies of ``paths`` (URL paths, starting with /)."""


class NoCdn:
    """No CDN (local development): records what would have been invalidated."""

    def __init__(self):
        self.invalidated: list[str] = []

    def invalidate(self, paths: list[str]) -> None:
        self.invalidated.extend(paths)


class CloudFrontCdn:
    """CloudFront invalidations. The first 1,000 paths a month are free; we send one per publish."""

    def __init__(self, distribution_id: str, client=None):
        self.distribution_id = distribution_id
        self.client = client or boto3.client("cloudfront")

    def invalidate(self, paths: list[str]) -> None:
        self.client.create_invalidation(
            DistributionId=self.distribution_id,
            InvalidationBatch={
                "Paths": {"Quantity": len(paths), "Items": paths},
                "CallerReference": f"publish-{time.time_ns()}",  # must be unique per request
            },
        )
