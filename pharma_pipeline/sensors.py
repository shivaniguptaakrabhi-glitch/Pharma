"""Dagster sensors: trigger Silver partitions from R2 partition ETag changes and Gold after Silver completes."""

from __future__ import annotations

import json
import posixpath
import re

from dagster import (
    AssetKey,
    DagsterRunStatus,
    MultiAssetSensorEvaluationContext,
    RunRequest,
    RunsFilter,
    SensorEvaluationContext,
    SkipReason,
    multi_asset_sensor,
    sensor,
)

from pharma_pipeline.assets.silver import SILVER_PARTITIONS
from pharma_pipeline.jobs import gold_job, silver_job
from pharma_pipeline.resources import R2Resource

_PARTITION_FILE_RE = re.compile(r"^(part_\d{2})\.(?:json|jsonl)$")
_ACTIVE_RUN_STATUSES = [
    DagsterRunStatus.QUEUED,
    DagsterRunStatus.NOT_STARTED,
    DagsterRunStatus.STARTING,
    DagsterRunStatus.STARTED,
]


@sensor(job=silver_job, minimum_interval_seconds=60)
def r2_partitions_sensor(context: SensorEvaluationContext, r2: R2Resource):
    """Watch <prefix>/partitions/ (with fallback to legacy <prefix>/shards/) in R2 for new/changed ETag objects."""
    s3 = r2.get_client()
    base_prefix = r2.prefix.rstrip("/")
    partitions_prefix = f"{base_prefix}/partitions/"
    legacy_shards_prefix = f"{base_prefix}/shards/"
    valid_partitions = set(SILVER_PARTITIONS.get_partition_keys())

    prev_etags: dict[str, str] = {}
    if context.cursor:
        try:
            prev_etags = json.loads(context.cursor)
        except json.JSONDecodeError:
            prev_etags = {}

    current_objects: dict[str, tuple[str, str, bool]] = {}
    paginator = s3.get_paginator("list_objects_v2")
    for prefix, is_legacy in ((partitions_prefix, False), (legacy_shards_prefix, True)):
        if is_legacy and len(current_objects) >= len(valid_partitions):
            break
        for page in paginator.paginate(Bucket=r2.bucket_name, Prefix=prefix):
            for obj in page.get("Contents", []) or []:
                key = obj.get("Key") or ""
                fname = posixpath.basename(key)
                m = _PARTITION_FILE_RE.match(fname)
                if not m:
                    continue
                partition_key = m.group(1)
                if partition_key not in valid_partitions or partition_key in current_objects:
                    continue
                etag = str(obj.get("ETag") or "").strip('"')
                if not etag:
                    etag = f"{obj.get('Size', 0)}:{obj.get('LastModified', '')}"
                current_objects[partition_key] = (etag, key, is_legacy)

    run_requests: list[RunRequest] = []
    updated_etags = dict(prev_etags)
    for partition_key in sorted(current_objects):
        etag, key, is_legacy = current_objects[partition_key]
        if prev_etags.get(partition_key) != etag:
            run_config = (
                {"ops": {"silver_postgres_medicines": {"config": {"r2_json_key": key}}}}
                if is_legacy
                else None
            )
            run_requests.append(
                RunRequest(
                    run_key=f"{partition_key}:{etag}",
                    partition_key=partition_key,
                    run_config=run_config,
                    tags={"dagster/concurrency_key": "silver_postgres"},
                )
            )
            updated_etags[partition_key] = etag

    if not run_requests:
        return SkipReason("No new or modified partition files found in R2.")

    context.update_cursor(json.dumps(updated_etags, sort_keys=True))
    return run_requests


@multi_asset_sensor(
    monitored_assets=[AssetKey("silver_postgres_medicines")],
    job=gold_job,
    minimum_interval_seconds=30,
)
def silver_to_gold_sensor(context: MultiAssetSensorEvaluationContext):
    """Trigger gold_job once all 10 Silver partitions are materialized and no silver_job runs are active/queued."""
    asset_key = AssetKey("silver_postgres_medicines")
    records = context.latest_materialization_records_by_partition(asset_key)
    if not records:
        return SkipReason("No new Silver partition materializations since last evaluation.")

    if not context.all_partitions_materialized(asset_key):
        materialized = context.instance.get_materialized_partitions(asset_key)
        missing = [p for p in SILVER_PARTITIONS.get_partition_keys() if p not in materialized]
        return SkipReason(f"Waiting for remaining Silver partitions before triggering Gold: {missing}")

    active_silver_runs = context.instance.get_runs(
        filters=RunsFilter(job_name="silver_job", statuses=_ACTIVE_RUN_STATUSES),
        limit=1,
    )
    if active_silver_runs:
        return SkipReason("Waiting for active/queued silver_job runs to complete before triggering Gold.")

    max_storage_id = max(rec.storage_id for rec in records.values())
    context.advance_all_cursors()
    return RunRequest(
        run_key=f"gold_after_silver_{max_storage_id}",
        run_config={"ops": {"gold_medicines": {"config": {"confirm_silver_complete": True}}}},
        tags={"dagster/concurrency_key": "gold_postgres"},
    )
