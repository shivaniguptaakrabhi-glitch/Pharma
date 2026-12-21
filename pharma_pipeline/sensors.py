"""Sensors.

r2_shards_sensor         level-triggered: "is the ETag of the shard in R2 the one we last loaded successfully?"
gold_automation_sensor   evaluates the Gold AutomationConditions (see assets/gold.py).

Why level- and not edge-triggered: a cursor that only remembers "ETags I already requested" forgets a shard whose run
failed, so it would stay stale until someone re-uploaded the file. Here the source of truth is the `source_etag` stored
in each successful Silver materialization, so a failed shard is retried after a 15-minute cooldown (up to MAX_ATTEMPTS
fast attempts) and then enters a 6-hour recovery probe interval so extended outages heal automatically without spamming.
"""

import json
import os
import posixpath
import re
import time
from pathlib import Path
from typing import Callable

import botocore.exceptions
from dagster import (
    AssetRecordsFilter,
    AssetSelection,
    AutomationConditionSensorDefinition,
    DagsterInstance,
    DagsterRunStatus,
    DefaultSensorStatus,
    RunRequest,
    RunsFilter,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    sensor,
)

from bronze.mapper import compute_urls_sha256, filter_mapped_urls, load_urls_from_txt, parse_urls_txt, write_urls_txt
from pharma_pipeline.assets.bronze import bronze_r2_partitions
from pharma_pipeline.assets.gold import gold_child_tables, gold_medicines
from pharma_pipeline.constants import (
    BRONZE_MAPPED_URLS_ASSET_KEY,
    BRONZE_MAP_JOB_NAME,
    BRONZE_POOL,
    POSTGRES_POOL,
    RUN_RETRY_ONLY_ON_CRASH_TAGS,
    SHARDS_PARTITIONS,
    SILVER_ASSET_KEY,
)
from pharma_pipeline.jobs import bronze_map_job, silver_job
from pharma_pipeline.resources import R2Resource

_SHARD_FILE_RE = re.compile(r"^(part_\d{2})\.(?:json|jsonl)$")
COOLDOWN_SECONDS = 15 * 60  # fast retry cooldown during initial MAX_ATTEMPTS
EXHAUSTED_COOLDOWN_SECONDS = 6 * 60 * 60  # slow recovery probe interval after fast retries exhaust
MAX_ATTEMPTS = 3  # fast retries per R2 object version before switching to EXHAUSTED_COOLDOWN_SECONDS
_IN_FLIGHT_STATUSES = [
    DagsterRunStatus.QUEUED,
    DagsterRunStatus.NOT_STARTED,
    DagsterRunStatus.MANAGED,
    DagsterRunStatus.STARTING,
    DagsterRunStatus.STARTED,
    DagsterRunStatus.CANCELING,
]

ShardObject = tuple[str, str]  # (r2 key, etag)


def list_r2_shards(
    s3,
    bucket: str,
    prefix: str | tuple[str, ...],
) -> tuple[dict[str, ShardObject], list[str]]:
    """Return ({partition_key: (key, etag)}, ignored_keys).

    Accepts a single prefix or ordered prefixes (e.g. partitions/ then legacy shards/).
    Within a prefix, if both .json and .jsonl exist the newest object wins; earlier
    prefixes take precedence over later fallback prefixes.
    """
    prefixes = (prefix,) if isinstance(prefix, str) else tuple(prefix)
    valid = set(SHARDS_PARTITIONS.get_partition_keys())
    found: dict[str, ShardObject] = {}
    ignored: list[str] = []

    for idx, pfx in enumerate(prefixes):
        if idx > 0 and len(found) >= len(valid):
            break
        newest: dict[str, tuple[object, ShardObject]] = {}
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=pfx):
            for obj in page.get("Contents") or []:
                key = obj.get("Key") or ""
                m = _SHARD_FILE_RE.match(posixpath.basename(key))
                if not m or m.group(1) not in valid:
                    if posixpath.basename(key):
                        ignored.append(key)
                    continue
                etag = str(obj.get("ETag") or "").strip('"') or f"{obj.get('Size', 0)}:{obj.get('LastModified', '')}"
                modified = obj.get("LastModified") or 0
                pk = m.group(1)
                if pk in found:
                    continue
                if pk not in newest or modified > newest[pk][0]:
                    newest[pk] = (modified, (key, etag))
        for pk, (_, value) in newest.items():
            found[pk] = value

    return found, sorted(ignored)


def loaded_etag(instance: DagsterInstance, partition_key: str) -> str | None:
    """ETag recorded by the latest materialization of this Silver partition, or None if it never loaded."""
    records = instance.fetch_materializations(
        AssetRecordsFilter(asset_key=SILVER_ASSET_KEY, asset_partitions=[partition_key]), limit=1
    ).records
    if not records:
        return None
    value = records[0].asset_materialization.metadata.get("source_etag")
    return (getattr(value, "value", None) or None) if value is not None else None


def run_in_flight(instance: DagsterInstance, partition_key: str) -> bool:
    return bool(
        instance.get_run_records(
            RunsFilter(statuses=_IN_FLIGHT_STATUSES, tags={"dagster/partition": partition_key}), limit=1
        )
    )


def _parse_cursor(raw: str | None) -> dict[str, dict]:
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    if not isinstance(data, dict):
        return {}
    out: dict[str, dict] = {}
    for pk, value in data.items():
        if isinstance(value, dict):
            out[pk] = value
        elif isinstance(value, str):  # legacy cursor: {partition: etag}
            out[pk] = {"etag": value, "attempts": 1, "at": 0.0}
    return out


def plan_shard_runs(
    current: dict[str, ShardObject],
    loaded: Callable[[str], str | None],
    in_flight: Callable[[str], bool],
    cursor: dict[str, dict],
    now: float,
    *,
    cooldown_seconds: float = COOLDOWN_SECONDS,
    exhausted_cooldown_seconds: float = EXHAUSTED_COOLDOWN_SECONDS,
) -> tuple[list[tuple[str, str, str, int]], dict[str, dict], list[str]]:
    """Pure planning step. Returns ([(partition, key, etag, attempt)], new_cursor, newly_exhausted_partitions)."""
    requests: list[tuple[str, str, str, int]] = []
    new_cursor: dict[str, dict] = {}
    newly_exhausted: list[str] = []
    for pk in sorted(current):
        key, etag = current[pk]
        if loaded(pk) == etag:
            continue  # up to date: nothing to do, forget any retry state
        state = cursor.get(pk) or {}
        if state.get("etag") == etag:
            attempts = int(state.get("attempts", 1))
            elapsed = now - float(state.get("at", 0.0))
            if attempts >= MAX_ATTEMPTS:
                if not state.get("exhausted_notified"):
                    newly_exhausted.append(pk)
                if in_flight(pk) or elapsed < exhausted_cooldown_seconds:
                    new_cursor[pk] = {**state, "exhausted_notified": True}
                    continue
                attempt = attempts + 1
                requests.append((pk, key, etag, attempt))
                new_cursor[pk] = {"etag": etag, "attempts": attempt, "at": now, "exhausted_notified": True}
                continue

            if in_flight(pk) or elapsed < cooldown_seconds:
                new_cursor[pk] = state
                continue
            attempt = attempts + 1
        else:
            attempt = 1  # first time we see this object version
        requests.append((pk, key, etag, attempt))
        new_cursor[pk] = {"etag": etag, "attempts": attempt, "at": now}
    return requests, new_cursor, newly_exhausted


@sensor(
    job=silver_job,
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.RUNNING,
    description="Requests a Silver run for every R2 shard whose ETag differs from the one last loaded successfully.",
)
def r2_shards_sensor(context: SensorEvaluationContext, r2: R2Resource):
    prefixes = (r2.partitions_prefix(), r2.shards_prefix())
    current, ignored = list_r2_shards(r2.get_client(), r2.bucket_name, prefixes)
    if ignored:
        context.log.warning(
            "Ignoring objects under %s that are not part_01..part_10 partitions: %s",
            r2.partitions_prefix(),
            ignored,
        )

    instance = context.instance
    requests, new_cursor, newly_exhausted = plan_shard_runs(
        current,
        loaded=lambda pk: loaded_etag(instance, pk),
        in_flight=lambda pk: run_in_flight(instance, pk),
        cursor=_parse_cursor(context.cursor),
        now=time.time(),
    )
    for pk in newly_exhausted:
        context.log.error(
            "Partition %s failed %d fast attempts for the current R2 object; backing off to %dh recovery probes.",
            pk,
            MAX_ATTEMPTS,
            EXHAUSTED_COOLDOWN_SECONDS // 3600,
        )

    run_requests = [
        RunRequest(
            run_key=f"{pk}:{etag}:{attempt}",
            partition_key=pk,
            run_config={"ops": {SILVER_ASSET_KEY.to_user_string(): {"config": {"r2_json_key": key}}}},
            tags={
                **RUN_RETRY_ONLY_ON_CRASH_TAGS,
                "dagster/concurrency_key": POSTGRES_POOL,
                "r2_etag": etag,
                "attempt": str(attempt),
            },
        )
        for pk, key, etag, attempt in requests
    ]
    return SensorResult(
        run_requests=run_requests,
        cursor=json.dumps(new_cursor, sort_keys=True),
        skip_reason=None if run_requests else "All R2 partitions are loaded, queued/running, cooling down or backed off.",
    )


bronze_automation_sensor = AutomationConditionSensorDefinition(
    name="bronze_automation_sensor",
    target=AssetSelection.assets(bronze_r2_partitions),
    minimum_interval_seconds=30,
    default_status=DefaultSensorStatus.RUNNING,
    description="Launches all 10 Bronze crawl partitions whenever mapped URLs update.",
)

gold_automation_sensor = AutomationConditionSensorDefinition(
    name="gold_automation_sensor",
    target=AssetSelection.assets(gold_medicines, gold_child_tables),
    minimum_interval_seconds=30,
    default_status=DefaultSensorStatus.RUNNING,
    description="Builds Gold once all Silver partitions are loaded, none is running or failed, and Silver changed.",
)


def _latest_mapped_urls_sha256(instance: DagsterInstance) -> str | None:
    records = instance.fetch_materializations(
        AssetRecordsFilter(asset_key=BRONZE_MAPPED_URLS_ASSET_KEY), limit=1
    ).records
    if not records:
        return None
    val = records[0].asset_materialization.metadata.get("urls_sha256")
    return (getattr(val, "value", None) or None) if val is not None else None


@sensor(
    job=bronze_map_job,
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.RUNNING,
    description="Triggers bronze_map_job (without DomainMapper full scan) whenever local output/urls.txt or R2 urls.txt adds new URLs.",
)
def urls_txt_sensor(context: SensorEvaluationContext, r2: R2Resource):
    out_dir = Path(os.getenv("PHARMA_OUTPUT_DIR", "output"))
    urls_txt = out_dir / "urls.txt"
    r2_cache_txt = out_dir / ".r2_urls_cache.txt"
    collected: list[str] = load_urls_from_txt(urls_txt)

    cursor_state: dict = {}
    if context.cursor:
        try:
            parsed = json.loads(context.cursor)
            if isinstance(parsed, dict):
                cursor_state = parsed
        except json.JSONDecodeError:
            cursor_state = {}

    r2_etag = str(cursor_state.get("r2_etag") or "")
    r2_key = r2.urls_txt_key()
    try:
        s3 = r2.get_client()
        head = s3.head_object(Bucket=r2.bucket_name, Key=r2_key)
        cur_etag = str(head.get("ETag") or "").strip('"')
        if cur_etag and (cur_etag != r2_etag or not r2_cache_txt.exists()):
            obj = s3.get_object(Bucket=r2.bucket_name, Key=r2_key)
            body = obj["Body"]
            try:
                parsed_r2 = parse_urls_txt(body.read().decode("utf-8", errors="ignore"))
            finally:
                body.close()
            write_urls_txt(r2_cache_txt, parsed_r2)
            r2_etag = cur_etag
    except botocore.exceptions.ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code not in {"404", "NoSuchKey", "NotFound", "NoSuchBucket"}:
            raise
    except Exception:
        # Local urls.txt still works cleanly if R2 is not configured in local-only setups
        pass

    r2_cached_urls = load_urls_from_txt(r2_cache_txt)
    merged_urls = filter_mapped_urls([*collected, *r2_cached_urls])
    if not merged_urls:
        return SkipReason("No URLs in local output/urls.txt or R2 urls.txt.")

    cur_sha256 = compute_urls_sha256(merged_urls)
    latest_sha256 = _latest_mapped_urls_sha256(context.instance)
    if cur_sha256 == latest_sha256:
        return SensorResult(
            run_requests=[],
            cursor=json.dumps({"urls_sha256": cur_sha256, "r2_etag": r2_etag}),
            skip_reason="urls.txt matches latest bronze_mapped_urls materialization.",
        )

    in_flight = bool(
        context.instance.get_run_records(
            RunsFilter(job_name=BRONZE_MAP_JOB_NAME, statuses=_IN_FLIGHT_STATUSES), limit=1
        )
    )
    if in_flight or cur_sha256 == cursor_state.get("triggered_sha256"):
        return SensorResult(
            run_requests=[],
            cursor=json.dumps({**cursor_state, "r2_etag": r2_etag}),
            skip_reason="bronze_map_job is already queued/running or already triggered for this urls.txt set.",
        )

    return SensorResult(
        run_requests=[
            RunRequest(
                run_key=f"urls_txt:{cur_sha256}",
                run_config={
                    "ops": {
                        BRONZE_MAPPED_URLS_ASSET_KEY.to_user_string(): {
                            "config": {
                                "scan_live": False,
                                "read_urls_file": True,
                                "merge_existing_manifest": True,
                            }
                        }
                    }
                },
                tags={
                    **RUN_RETRY_ONLY_ON_CRASH_TAGS,
                    "dagster/concurrency_key": BRONZE_POOL,
                    "urls_sha256": cur_sha256,
                },
            )
        ],
        cursor=json.dumps(
            {
                "urls_sha256": cur_sha256,
                "triggered_sha256": cur_sha256,
                "r2_etag": r2_etag,
            }
        ),
    )
