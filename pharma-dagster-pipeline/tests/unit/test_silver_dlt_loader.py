"""Unit tests for silver/dlt_loader.py and pharma_pipeline/assets/silver.py."""

from __future__ import annotations

from pathlib import Path

from botocore.exceptions import ClientError
from dagster import Failure
from dlt.pipeline.exceptions import PipelineStepFailed

from pharma_pipeline.assets.silver import _as_failure
from silver.dlt.dlt_loader import (
    SilverLoadError,
    SilverLockError,
    SilverQualityGateError,
    _find_unwrapped_cause,
    _open_input_source,
)
from silver.normalization.normalize import JSONStreamError
from tests.conftest import FakeS3Client


def test_find_unwrapped_cause_extracts_root_error():
    root = SilverQualityGateError("too many bad records", stats={"error_rate": 0.5})
    wrapped = RuntimeError("outer")
    wrapped.__cause__ = root
    assert _find_unwrapped_cause(wrapped) is root

    s3_err = ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject")
    wrapped2 = RuntimeError("outer2")
    wrapped2.__cause__ = s3_err
    assert _find_unwrapped_cause(wrapped2) is s3_err


def test_open_input_source_from_s3_and_local(tmp_path: Path, fake_s3: FakeS3Client):
    fake_s3.put_object("test-bucket", "1mg/partitions/part_01.json", '[{"medicine_id": "1"}]')
    fake_s3.put_object("test-bucket", "1mg/images/1.jpg", b"img")

    _stream, source_key, etag, verified_imgs = _open_input_source(
        s3_bucket="test-bucket",
        s3_key="1mg/partitions/part_01.json",
        input_path=None,
        s3_image_prefix="1mg/images",
        input_fmt="json",
        s3_client=fake_s3,
    )
    assert source_key == "s3://test-bucket/1mg/partitions/part_01.json"
    assert etag is not None
    assert verified_imgs == {"1mg/images/1.jpg"}

    local_file = tmp_path / "part_01.json"
    local_file.write_text("[]", encoding="utf-8")
    _stream2, source_key2, etag2, verified2 = _open_input_source(
        s3_bucket=None,
        s3_key=None,
        input_path=local_file,
        s3_image_prefix=None,
        input_fmt="json",
        s3_client=None,
    )
    assert source_key2 == str(local_file)
    assert etag2 is None
    assert verified2 is None


def test_silver_as_failure_classifies_permanent_vs_transient():
    # Transient lock error -> None (allows Dagster RetryPolicy)
    assert _as_failure(SilverLockError("busy"), "part_01") is None

    # Permanent 404 -> non-retryable Failure
    not_found = ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject")
    f_404 = _as_failure(not_found, "part_01")
    assert isinstance(f_404, Failure) and f_404.allow_retries is False

    # Permanent JSON error -> non-retryable Failure
    f_json = _as_failure(JSONStreamError("bad json", line=1, col=1, char_offset=0, record_index=0), "part_01")
    assert isinstance(f_json, Failure) and f_json.allow_retries is False

    # Permanent quality gate -> non-retryable Failure with metadata
    f_gate = _as_failure(SilverLoadError("bad batch", stats={"bad": 5}), "part_01")
    assert isinstance(f_gate, Failure) and f_gate.allow_retries is False

    # dlt extract/normalize failure -> non-retryable Failure
    from types import SimpleNamespace

    dlt_fail = PipelineStepFailed(
        pipeline=SimpleNamespace(pipeline_name="pharma", has_pending_data=False),
        step="normalize",
        load_id="load-1",
        step_info=None,
        exception=ValueError("contract"),
    )
    f_dlt = _as_failure(dlt_fail, "part_01")
    assert isinstance(f_dlt, Failure) and f_dlt.allow_retries is False
