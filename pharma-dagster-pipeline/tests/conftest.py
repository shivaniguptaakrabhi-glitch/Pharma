"""Shared fixtures and in-memory R2/S3 fake for unit and integration tests."""

from __future__ import annotations

import io
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError

from pharma_pipeline.resources import R2Resource


class _FakeBody(io.BytesIO):
    """BytesIO-backed S3 StreamingBody stub compatible with io.TextIOWrapper and gzip.GzipFile."""


class _FakePaginator:
    def __init__(self, client: "FakeS3Client"):
        self._client = client

    def paginate(self, Bucket: str, Prefix: str = "", **_kwargs: Any):
        bucket_data = self._client.buckets.get(Bucket, {})
        contents = [
            {
                "Key": key,
                "Size": len(entry["body"]),
                "ETag": f'"{entry["etag"]}"',
                "LastModified": entry["last_modified"],
            }
            for key, entry in sorted(bucket_data.items())
            if key.startswith(Prefix)
        ]
        yield {"Contents": contents}


class FakeS3Client:
    """In-memory S3/R2 client implementing the subset of boto3 used by bronze & silver."""

    def __init__(self, bucket: str = "test-bucket"):
        self.buckets: dict[str, dict[str, dict[str, Any]]] = {bucket: {}}
        self._seq = 0

    def _next_etag(self) -> str:
        self._seq += 1
        return f"etag-{self._seq}"

    @staticmethod
    def _not_found(key: str) -> ClientError:
        return ClientError({"Error": {"Code": "NoSuchKey", "Message": f"Not found: {key}"}}, "GetObject")

    def head_bucket(self, Bucket: str) -> dict[str, Any]:
        if Bucket not in self.buckets:
            raise ClientError({"Error": {"Code": "NoSuchBucket", "Message": Bucket}}, "HeadBucket")
        return {}

    def put_object(self, Bucket: str, Key: str, Body: bytes | str, **_kwargs: Any) -> dict[str, Any]:
        data = Body.encode("utf-8") if isinstance(Body, str) else bytes(Body)
        etag = self._next_etag()
        self.buckets.setdefault(Bucket, {})[Key] = {
            "body": data,
            "etag": etag,
            "last_modified": datetime.now(timezone.utc),
        }
        return {"ETag": f'"{etag}"'}

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        entry = self.buckets.get(Bucket, {}).get(Key)
        if entry is None:
            raise self._not_found(Key)
        return {
            "Body": _FakeBody(entry["body"]),
            "ContentLength": len(entry["body"]),
            "ETag": f'"{entry["etag"]}"',
            "LastModified": entry["last_modified"],
        }

    def head_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        entry = self.buckets.get(Bucket, {}).get(Key)
        if entry is None:
            raise self._not_found(Key)
        return {
            "ContentLength": len(entry["body"]),
            "ETag": f'"{entry["etag"]}"',
            "LastModified": entry["last_modified"],
        }

    def delete_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        self.buckets.get(Bucket, {}).pop(Key, None)
        return {}

    def upload_file(self, Filename: str, Bucket: str, Key: str, **_kwargs: Any) -> None:
        self.put_object(Bucket=Bucket, Key=Key, Body=Path(Filename).read_bytes())

    def upload_fileobj(self, Fileobj: io.BytesIO, Bucket: str, Key: str, **_kwargs: Any) -> None:
        self.put_object(Bucket=Bucket, Key=Key, Body=Fileobj.read())

    def download_file(self, Bucket: str, Key: str, Filename: str) -> None:
        entry = self.buckets.get(Bucket, {}).get(Key)
        if entry is None:
            raise self._not_found(Key)
        Path(Filename).parent.mkdir(parents=True, exist_ok=True)
        Path(Filename).write_bytes(entry["body"])

    def get_paginator(self, name: str) -> _FakePaginator:
        assert name == "list_objects_v2"
        return _FakePaginator(self)


class FakeR2Resource(R2Resource):
    """R2Resource subclass returning a shared FakeS3Client."""

    _client: Any = None

    def get_client(self):
        return self._client


@pytest.fixture()
def fake_s3() -> FakeS3Client:
    return FakeS3Client(bucket="test-bucket")


@pytest.fixture()
def fake_r2(fake_s3: FakeS3Client) -> FakeR2Resource:
    r2 = FakeR2Resource(
        bucket_name="test-bucket",
        access_key_id="test-key",
        secret_access_key="test-secret",
        prefix="1mg",
        public_base_url="https://cdn.example.com",
    )
    object.__setattr__(r2, "_client", fake_s3)
    return r2
