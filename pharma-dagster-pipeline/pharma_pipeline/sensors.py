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
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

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
    sensor,
)

from bronze.tata_1mg.cycle import cycle_path, load_cycle, parse_iso
from pharma_pipeline.assets.bronze import _restore_file_from_r2, bronze_r2_partitions
from pharma_pipeline.assets.gold import gold_child_tables, gold_medicines, gold_v2_catalog
from pharma_pipeline.constants import (
    BRONZE_CYCLE_JOB_NAME,
    POSTGRES_POOL,
    RUN_RETRY_ONLY_ON_CRASH_TAGS,
    SHARDS_PARTITIONS,
    SILVER_ASSET_KEY,
)
from pharma_pipeline.jobs import bronze_cycle_job, silver_job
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


_ACTIVE_RUN_STATUSES = [
    DagsterRunStatus.QUEUED,
    DagsterRunStatus.NOT_STARTED,
    DagsterRunStatus.STARTING,
    DagsterRunStatus.STARTED,
]


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, default))
    except ValueError:
        return default


def decide_cycle(state: dict | None, now: datetime, *, interval_days: float, refresh_days: float, retry_hours: float):
    """Pure decision for bronze_cycle_sensor: returns (start_now, full_refresh, reason)."""
    if state is None:
        return True, False, "no cycle has run yet"

    last_refresh = parse_iso(state.get("last_full_refresh_at"))
    refresh_due = last_refresh is not None and now - last_refresh >= timedelta(days=refresh_days)

    if state.get("status") == "finished":
        finished = parse_iso(state.get("finished_at")) or parse_iso(state.get("last_finished_at"))
        blocked = bool(state.get("stages", {}).get("crawl", {}).get("blocked_captcha"))
        wait = timedelta(hours=retry_hours) if blocked else timedelta(days=interval_days)
        if finished is None or now - finished >= wait:
            why = "the last crawl was stopped by an anti-bot page, continuing" if blocked else "the interval since the last cycle has passed"
            return True, refresh_due, why
        return False, False, f"last cycle finished {finished:%Y-%m-%d %H:%M} UTC; next one is due {finished + wait:%Y-%m-%d %H:%M} UTC"

    # status "running" but no Dagster run is active: the cycle was interrupted
    touched = parse_iso(state.get("updated_at")) or parse_iso(state.get("started_at"))
    wait = timedelta(hours=retry_hours)
    if touched is None or now - touched >= wait:
        return True, bool(state.get("full_refresh")) or refresh_due, "the previous cycle was interrupted"
    return False, False, f"the previous cycle was interrupted at {touched:%H:%M} UTC; retrying after {retry_hours:g} h"


@sensor(
    job=bronze_cycle_job,
    minimum_interval_seconds=300,
    default_status=DefaultSensorStatus.RUNNING,
    description=(
        "Starts bronze_cycle_job (map -> crawl -> R2 -> Postgres -> images -> partitions) when Dagster starts and "
        "whenever the last cycle is older than PHARMA_CYCLE_INTERVAL_DAYS (7). Every PHARMA_FULL_REFRESH_DAYS (30) the "
        "cycle also re-crawls URLs that were crawled before. Turn it on after the test run succeeded."
    ),
)
def bronze_cycle_sensor(context: SensorEvaluationContext, r2:R2Resource):
    active = context.instance.get_runs(
        filters=RunsFilter(job_name=BRONZE_CYCLE_JOB_NAME, statuses=_ACTIVE_RUN_STATUSES), limit=1
    )
    if active:
        return SensorResult(skip_reason="A cycle is running.")
    
    _restore_file_from_r2(cycle_path(), r2, "cycle_state.json")
    now = datetime.now(timezone.utc)
    start, full_refresh, reason = decide_cycle(
        load_cycle(),
        now,
        interval_days=_env_float("PHARMA_CYCLE_INTERVAL_DAYS", 7),
        refresh_days=_env_float("PHARMA_FULL_REFRESH_DAYS", 30),
        retry_hours=_env_float("PHARMA_CYCLE_RETRY_HOURS", 6),
    )
    if not start:
        return SensorResult(skip_reason=reason)

    context.log.info("Starting a cycle (%s)%s", reason, " with a full refresh" if full_refresh else "")
    return SensorResult(
        run_requests=[
            RunRequest(
                run_key=f"cycle-{now:%Y%m%d%H%M}",
                run_config={"ops": {"bronze_mapped_urls": {"config": {"full_refresh": full_refresh}}}},
                tags={**RUN_RETRY_ONLY_ON_CRASH_TAGS, "reason": reason[:100]},
            )
        ]
    )


bronze_automation_sensor = AutomationConditionSensorDefinition(
    name="bronze_automation_sensor",
    target=AssetSelection.assets(bronze_r2_partitions),
    minimum_interval_seconds=30,
    default_status=DefaultSensorStatus.STOPPED,  # her own crawl would overwrite part_XX.json; start it manually if wanted
    description="Launches all 10 Bronze crawl partitions whenever mapped URLs update.",
)

gold_automation_sensor = AutomationConditionSensorDefinition(
    name="gold_automation_sensor",
    target=AssetSelection.assets(gold_medicines, gold_child_tables, gold_v2_catalog),
    minimum_interval_seconds=30,
    default_status=DefaultSensorStatus.RUNNING,
    description="Builds Gold (v1 + unified Gold v2) once all Silver partitions are loaded, none is running or failed, and Silver changed.",
)
