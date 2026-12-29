"""Bronze-stage Dagster assets: map Tata 1mg URLs once, crawl deterministic partitions, and upload to R2."""

import asyncio
import json
import logging
from contextlib import contextmanager
import os
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import botocore.exceptions
from dagster import (
    AssetExecutionContext,
    AutomationCondition,
    Backoff,
    Config,
    Failure,
    Jitter,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    asset,
)
from pharma_pipeline.constants import POSTGRES_POOL
from bronze.tata_1mg.cycle import seed_state_from_urls
from bronze.tata_1mg.r2_upload import read_records

from bronze.tata_1mg.crawler import run_mapped_crawl, run_urls
from bronze.tata_1mg.cycle import (
    add_pending_file,
    count_new_urls,
    ensure_cycle,
    ensure_state_db,
    finish_cycle,
    mark_all_stale,
    pending_files as cycle_pending_files,
    recently_dead_urls,
    repair_json_array,
    set_stage,
    start_cycle,
    done_urls,
)
from bronze.tata_1mg.mapper import (
    DEFAULT_CONCURRENCY,
    DEFAULT_MAX_URLS,
    DEFAULT_SOURCE,
    DEFAULT_SOURCE_TIMEOUT,
    TARGET_DOMAIN,
    map_required_urls,
)
from bronze.tata_1mg.r2_upload import (
    R2PipelineError,
    backfill_images,
    load_medicines_to_postgres,
    repartition_raw,
    upload_data_batches,
    upload_file_to_s3,
    upload_images_to_s3,
    upload_raw_html_to_s3,
)

from pharma_pipeline.constants import (
    BRONZE_MAPPED_URLS_ASSET_KEY,
    BRONZE_PARTITIONS_ASSET_KEY,
    BRONZE_POOL,
    SHARDS_PARTITIONS,
)
from pharma_pipeline.resources import R2Resource

__all__ = [
    "BronzeCrawlConfig",
    "BronzeMapConfig",
    "bronze_mapped_urls",
    "bronze_r2_partitions",
    "CycleCrawlConfig",
    "crawled_data_file",
    "RawUploadConfig",
    "ImageBackfillConfig",
    "raw_data_in_r2",
    "medicines_in_postgres",
    "images_in_r2",
    "partitions_in_r2",
]

_MISSING_R2_CODES = {"404", "NoSuchKey", "NotFound", "NoSuchBucket"}


def _skip_dead_days() -> float:
    """Pages that answered 'not found' are not retried for this many days (PHARMA_SKIP_DEAD_DAYS, default 30)."""
    try:
        return float(os.getenv("PHARMA_SKIP_DEAD_DAYS", "30"))
    except ValueError:
        return 30.0


def _output_dir() -> Path:
    return Path(os.getenv("PHARMA_OUTPUT_DIR", "output"))


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.stem}_", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fp:
            json.dump(payload, fp, ensure_ascii=False)
        os.replace(tmp_path, path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)


def _parse_mapped_payload(raw: Any) -> tuple[list[str], str | None]:
    if isinstance(raw, list):
        return [str(u) for u in raw if u], None
    if isinstance(raw, dict) and isinstance(raw.get("urls"), list):
        cycle_id = str(raw["cycle_id"]) if raw.get("cycle_id") else None
        return [str(u) for u in raw["urls"] if u], cycle_id
    raise ValueError("Invalid mapped_urls manifest format; expected list or dict with 'urls'")


def _load_cached_mapped_urls(out: Path, r2: R2Resource) -> tuple[list[str] | None, str | None, str]:
    """Load mapped URLs from local output/mapped_urls.json or R2, returning (urls, cycle_id, source)."""
    local_manifest = out / "mapped_urls.json"
    if local_manifest.exists():
        raw = json.loads(local_manifest.read_text(encoding="utf-8"))
        urls, cycle_id = _parse_mapped_payload(raw)
        return urls, cycle_id, str(local_manifest)

    key = r2.mapped_urls_key()
    try:
        s3 = r2.get_client()
        obj = s3.get_object(Bucket=r2.bucket_name, Key=key)
        body = obj["Body"]
        try:
            raw = json.loads(body.read().decode("utf-8"))
        finally:
            body.close()
        urls, cycle_id = _parse_mapped_payload(raw)
        return urls, cycle_id, f"s3://{r2.bucket_name}/{key}"
    except botocore.exceptions.ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in _MISSING_R2_CODES:
            return None, None, "live_domain_mapper"
        raise
    
def _state_r2_key(r2: R2Resource, name: str) -> str:
    return f"{r2.resolved_prefix()}/_state/{name}"


def _backup_file_to_r2(local_path: Path, r2: R2Resource, name: str) -> None:
    if local_path.is_file():
        upload_file_to_s3(local_path, r2.bucket_name, _state_r2_key(r2, name), s3_client=r2.get_client())


def _restore_file_from_r2(local_path: Path, r2: R2Resource, name: str) -> bool:
    if local_path.is_file():
        return False
    try:
        local_path.parent.mkdir(parents=True, exist_ok=True)
        r2.get_client().download_file(r2.bucket_name, _state_r2_key(r2, name), str(local_path))
        return True
    except botocore.exceptions.ClientError as exc:
        if str(exc.response.get("Error", {}).get("Code", "")) in _MISSING_R2_CODES:
            return False
        raise


def _seed_db_from_r2_partitions(db: Path, r2: R2Resource) -> int:
    s3 = r2.get_client()
    urls: list[str] = []
    for shard_id in SHARDS_PARTITIONS.get_partition_keys():
        key = r2.shard_json_key(shard_id)
        try:
            urls.extend(str(rec["source_url"]) for rec in read_records(s3, r2.bucket_name, key) if rec.get("source_url"))
        except botocore.exceptions.ClientError as exc:
            if str(exc.response.get("Error", {}).get("Code", "")) not in _MISSING_R2_CODES:
                raise
    return seed_state_from_urls(db, urls) if urls else 0


class BronzeMapConfig(Config):
    """Configuration for DomainMapper URL discovery."""

    domain: str = TARGET_DOMAIN
    source: str = DEFAULT_SOURCE
    max_urls: int = DEFAULT_MAX_URLS
    concurrency: int = DEFAULT_CONCURRENCY
    source_timeout: int = DEFAULT_SOURCE_TIMEOUT
    upload_to_r2: bool = True
    full_refresh: bool = False  # True = this cycle also re-crawls URLs that were crawled before


class BronzeCrawlConfig(Config):
    """Configuration for per-partition Bronze crawling and R2 upload."""

    concurrency: int = 10
    limit: int | None = None
    delay: float = 0.0
    retries: int = 3
    fmt: str = "json"
    download_images: bool = True
    save_html: bool = False
    upload_to_r2: bool = True
    use_cached_mapped_urls: bool = True
    reset_state: bool = False
    resume_existing: bool = True
    map_source: str = DEFAULT_SOURCE
    map_concurrency: int = DEFAULT_CONCURRENCY
    map_timeout: int = DEFAULT_SOURCE_TIMEOUT


@asset(
    group_name="bronze",
    key=BRONZE_MAPPED_URLS_ASSET_KEY,
    retry_policy=RetryPolicy(max_retries=2, delay=60, backoff=Backoff.EXPONENTIAL),
    pool=BRONZE_POOL,
    kinds={"crawl4ai", "r2"},
    description="Discovers and filters Tata 1mg /drugs/ and /generics/ URLs once per crawl cycle.",
)
def bronze_mapped_urls(
    context: AssetExecutionContext,
    config: BronzeMapConfig,
    r2: R2Resource,
) -> MaterializeResult:
    start_cycle(full_refresh=config.full_refresh, out=_output_dir())
    urls = asyncio.run(
        map_required_urls(
            domain=config.domain,
            source=config.source,
            max_urls=config.max_urls,
            concurrency=config.concurrency,
            source_timeout=config.source_timeout,
        )
    )
    cycle_id = uuid.uuid4().hex[:12]
    mapped_at = datetime.now(timezone.utc).isoformat()

    out = _output_dir()
    manifest_path = out / "mapped_urls.json"
    _atomic_write_json(
        manifest_path,
        {"cycle_id": cycle_id, "mapped_at": mapped_at, "domain": config.domain, "urls": urls},
    )

    drugs_count = sum(1 for u in urls if urlparse(u).path.strip("/").startswith("drugs/"))
    generics_count = sum(1 for u in urls if urlparse(u).path.strip("/").startswith("generics/"))

    # which of these URLs has the crawler not finished yet? (nothing is deleted or reset here)
    state_db, seeded = ensure_state_db(out)
    new_urls = count_new_urls(urls, state_db, _skip_dead_days())
    set_stage("map", out=out, total_urls=len(urls), new_urls=new_urls, seeded_from_files=seeded,
              full_refresh=config.full_refresh)
    context.log.info("%d of %d mapped URLs are new (not crawled yet)%s", new_urls, len(urls),
                     f"; progress file rebuilt from existing data files ({seeded} URLs)" if seeded else "")

    r2_key = ""
    if config.upload_to_r2:
        s3 = r2.get_client()
        r2_key = r2.mapped_urls_key()
        upload_file_to_s3(manifest_path, r2.bucket_name, r2_key, s3_client=s3)

    context.log.info(
        "Mapped %d URLs (drugs=%d, generics=%d, cycle=%s)",
        len(urls),
        drugs_count,
        generics_count,
        cycle_id,
    )
    return MaterializeResult(
        metadata={
            "cycle_id": MetadataValue.text(cycle_id),
            "mapped_at": MetadataValue.text(mapped_at),
            "total_urls": len(urls),
            "new_urls": new_urls,
            "full_refresh": config.full_refresh,
            "drugs_urls": drugs_count,
            "generics_urls": generics_count,
            "local_path": MetadataValue.text(str(manifest_path)),
            "r2_key": MetadataValue.text(r2_key),
        }
    )


@asset(
    group_name="bronze",
    key=BRONZE_PARTITIONS_ASSET_KEY,
    deps=[BRONZE_MAPPED_URLS_ASSET_KEY],
    partitions_def=SHARDS_PARTITIONS,
    automation_condition=AutomationCondition.eager(),
    retry_policy=RetryPolicy(max_retries=2, delay=120, backoff=Backoff.EXPONENTIAL, jitter=Jitter.PLUS_MINUS),
    pool=BRONZE_POOL,
    kinds={"crawl4ai", "r2"},
    description="Crawls one deterministic CRC32 URL partition from 1mg.com and uploads partition JSON/images to R2.",
)
def bronze_r2_partitions(
    context: AssetExecutionContext,
    config: BronzeCrawlConfig,
    r2: R2Resource,
) -> MaterializeResult:
    shard_id = context.partition_key
    total_partitions = len(SHARDS_PARTITIONS.get_partition_keys())
    partition_index = int(shard_id.split("_")[1])

    out = _output_dir()
    ext = "jsonl" if config.fmt == "jsonl" else "json"
    output_path = out / "partitions" / f"{shard_id}.{ext}"
    state_db = out / f"crawl_state_{shard_id}.sqlite"
    cycle_marker = out / f".crawl_cycle_{shard_id}"
    images_dir = (out / "images" / shard_id) if config.download_images else None
    html_dir = (out / "raw" / shard_id) if config.save_html else None

    urls: list[str] | None = None
    cycle_id: str | None = None
    url_source = "live_domain_mapper"
    if config.use_cached_mapped_urls:
        urls, cycle_id, url_source = _load_cached_mapped_urls(out, r2)

    recorded_cycle = cycle_marker.read_text(encoding="utf-8").strip() if cycle_marker.exists() else None
    should_reset = config.reset_state or (
        not config.resume_existing and cycle_id is not None and recorded_cycle != cycle_id
    )
    if should_reset:
        context.log.info("Starting fresh crawl cycle %s for %s (previous cycle=%s)", cycle_id, shard_id, recorded_cycle)
        state_db.unlink(missing_ok=True)
        output_path.unlink(missing_ok=True)
    if cycle_id is not None:
        cycle_marker.parent.mkdir(parents=True, exist_ok=True)
        cycle_marker.write_text(cycle_id, encoding="utf-8")

    stats = asyncio.run(
        run_mapped_crawl(
            output_path=output_path,
            state_db=state_db,
            concurrency=config.concurrency,
            limit=config.limit,
            delay=config.delay,
            retries=config.retries,
            fmt=config.fmt,
            images_dir=images_dir,
            html_dir=html_dir,
            map_source=config.map_source,
            map_concurrency=config.map_concurrency,
            map_timeout=config.map_timeout,
            partition_index=partition_index,
            total_partitions=total_partitions,
            urls=urls,
        )
    )

    if stats.get("blocked_captcha"):
        raise Failure(
            f"Partition {shard_id}: crawl stopped on anti-bot/CAPTCHA challenge; SQLite checkpoint preserved.",
            metadata={
                "partition": MetadataValue.text(shard_id),
                "ok": stats.get("ok", 0),
                "other": stats.get("other", 0),
                "pending_urls": stats.get("pending_urls", 0),
            },
            allow_retries=False,
        )

    r2_key = ""
    r2_etag = ""
    images_uploaded = 0
    raw_uploaded = 0
    if config.upload_to_r2 and output_path.exists():
        s3 = r2.get_client()
        r2_key = f"{r2.partitions_prefix()}{output_path.name}"
        upload_file_to_s3(output_path, r2.bucket_name, r2_key, s3_client=s3)
        head = s3.head_object(Bucket=r2.bucket_name, Key=r2_key)
        r2_etag = str(head.get("ETag") or "").strip('"')
        if images_dir is not None:
            images_uploaded = upload_images_to_s3(
                images_dir,
                bucket=r2.bucket_name,
                prefix=r2.image_prefix(),
                s3_client=s3,
            )
        if html_dir is not None:
            raw_uploaded = upload_raw_html_to_s3(
                html_dir,
                bucket=r2.bucket_name,
                prefix=r2.raw_prefix(),
                s3_client=s3,
            )

    context.log.info(
        "Bronze %s: total_urls=%d pending=%d ok=%d other=%d r2_key=%s",
        shard_id,
        stats["total_urls"],
        stats["pending_urls"],
        stats["ok"],
        stats["other"],
        r2_key or "(local only)",
    )
    return MaterializeResult(
        metadata={
            "partition": MetadataValue.text(shard_id),
            "cycle_id": MetadataValue.text(cycle_id or ""),
            "url_source": MetadataValue.text(url_source),
            "total_urls": stats["total_urls"],
            "pending_urls": stats["pending_urls"],
            "crawled_ok": stats["ok"],
            "skipped_or_error": stats["other"],
            "local_path": MetadataValue.text(str(output_path)),
            "r2_key": MetadataValue.text(r2_key),
            "r2_etag": MetadataValue.text(r2_etag),
            "images_uploaded": images_uploaded,
            "raw_html_uploaded": raw_uploaded,
        }
    )


# ---------------------------------------------------------------------------------------------------------------------
# Upload steps (bronze/r2_upload.py):
#   data file -> R2 (<prefix>/raw/)  ->  Postgres  ->  images -> R2 (<prefix>/images/)  ->  10 partitions (<prefix>/partitions/)
# The last step writes part_01..part_10.json; r2_shards_sensor sees them and starts Silver, then Gold.
# ---------------------------------------------------------------------------------------------------------------------


class CycleCrawlConfig(Config):
    concurrency: int = 10
    limit: int | None = None  # e.g. 50 = crawl only 50 pending URLs (test run)
    delay: float = 0.0
    retries: int = 3
    download_images: bool = True
    save_html: bool = False


class RawUploadConfig(Config):
    data_file: str | None = None  # empty = every crawled file of the cycle that is not yet uploaded
    workers: int = 3
    limit: int | None = None  # e.g. 20 = test with the first 20 records only


class ImageBackfillConfig(Config):
    workers: int = 3
    limit: int | None = None


@contextmanager
def _logs_to_dagster(context: AssetExecutionContext, *logger_names: str):
    """The bronze modules write progress with the logging module; show it in the Dagster run log."""

    class _Handler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            level = logging.getLevelName(record.levelno).lower()
            getattr(context.log, level if level in ("debug", "info", "warning", "error") else "info")(record.getMessage())

    handler = _Handler()
    loggers = [logging.getLogger(n) for n in logger_names]
    old_levels = [lg.level for lg in loggers]
    for lg in loggers:
        lg.addHandler(handler)
        lg.setLevel(logging.INFO)
    try:
        yield
    finally:
        for lg, level in zip(loggers, old_levels):
            lg.removeHandler(handler)
            lg.setLevel(level)


def _r2_logs_to_dagster(context: AssetExecutionContext):
    return _logs_to_dagster(context, "bronze.r2_upload")


def _as_failure(exc: R2PipelineError) -> Failure:
    return Failure(str(exc), allow_retries=False)  # a problem the user must fix: retrying will not help


def _files_for_upload(data_file: str | None) -> list[str]:
    """The file given in the run config, else every crawled file of the cycle that is still waiting to be uploaded."""
    return [data_file] if data_file else cycle_pending_files(_output_dir())


def _nothing_to_do(context: AssetExecutionContext, step: str) -> MaterializeResult:
    context.log.info("%s: the crawl produced no new data file, nothing to do.", step)
    return MaterializeResult(metadata={"skipped": MetadataValue.bool(True)})


@asset(
    group_name="bronze",
    deps=[bronze_mapped_urls],
    retry_policy=RetryPolicy(max_retries=1, delay=120),
    pool=BRONZE_POOL,
    kinds={"python", "crawler"},
    description=(
        "Crawls and extracts the URLs the crawler has not finished yet (all URLs after a full-refresh mapping) into a "
        "new dated file output/1mg_data_<date>.json and downloads the product images. Stops cleanly on an anti-bot page."
    ),
)
def crawled_data_file(context: AssetExecutionContext, config: CycleCrawlConfig, r2: R2Resource) -> MaterializeResult:
    out = _output_dir()
    urls, _, _ = _load_cached_mapped_urls(out, r2)
    if urls is None:
        raise Failure("mapped_urls.json is missing locally and in R2: run bronze_mapped_urls first.", allow_retries=False)

    cycle = ensure_cycle(out)
    data_file = Path(cycle["data_file"])

    # a hard stop (power cut, killed process) can leave a data file without its closing bracket
    for leftover in {*cycle["pending_files"], str(data_file)}:
        if Path(leftover).is_file() and repair_json_array(Path(leftover)):
            context.log.warning("Repaired the unfinished data file %s", leftover)

    _restore_file_from_r2(out / "crawl_state.sqlite", r2, "crawl_state.sqlite")
    state_db, seeded = ensure_state_db(out)
    if seeded == 0 and not done_urls(state_db):
        seeded = _seed_db_from_r2_partitions(state_db, r2)
    stale = 0
    if cycle.get("full_refresh") and not cycle.get("stages", {}).get("refresh", {}).get("marked"):
        stale = mark_all_stale(state_db)  # once per cycle: a retry of this step must continue, not start over
        set_stage("refresh", out=out, marked=True, stale_urls=stale)
        context.log.info("Full refresh: %d finished URLs are crawled again.", stale)

    dead = recently_dead_urls(state_db, _skip_dead_days())
    if dead:
        urls = [u for u in urls if u not in dead]
        context.log.info("Skipping %d pages that answered 'not found' in the last %g days.", len(dead), _skip_dead_days())

    with _logs_to_dagster(context, "bronze.crawler"):
        try:
            result = asyncio.run(
                run_urls(
                    urls=urls,
                    output_path=data_file,
                    state_db=state_db,
                    concurrency=config.concurrency,
                    limit=config.limit,
                    delay=config.delay,
                    retries=config.retries,
                    fmt="json",
                    images_dir=(out / "images") if config.download_images else None,
                    html_dir=(out / "raw") if config.save_html else None,
                )
            )
        finally:
            if data_file.is_file() and data_file.stat().st_size > 16:
                add_pending_file(data_file, out=out)
            _backup_file_to_r2(state_db, r2, "crawl_state.sqlite")
            _backup_file_to_r2(out / "cycle_state.json", r2, "cycle_state.json")
            
            
    records = int(result.get("ok", 0))
    blocked = bool(result.get("blocked_captcha"))
    complete = (not blocked) and config.limit is None
    # the file may also hold records from an earlier attempt of this same cycle: only an EMPTY file is removed
    has_content = data_file.is_file() and data_file.stat().st_size > 16
    if has_content:
        add_pending_file(data_file, out=out)
    elif data_file.is_file():
        data_file.unlink()
    if blocked:
        context.log.warning(
            "Stopped by an anti-bot page after %d records. The progress is saved; the next cycle continues from here.",
            records,
        )
    set_stage("crawl", out=out, records=records, other=int(result.get("other", 0)),
              pending_urls=int(result.get("pending_urls", 0)), blocked_captcha=blocked, complete=complete,
              data_file=str(data_file) if has_content else "")
    context.log.info("Crawl finished: %d new records%s.", records, f" in {data_file.name}" if has_content else "")
    return MaterializeResult(
        metadata={
            "new_records": records,
            "other_results": int(result.get("other", 0)),
            "pending_urls_at_start": int(result.get("pending_urls", 0)),
            "blocked_by_captcha": MetadataValue.bool(blocked),
            "data_file": MetadataValue.text(str(data_file) if has_content else "(none)"),
            "progress_file_seeded": seeded,
            "marked_for_refresh": stale,
            "skipped_not_found_pages": len(dead),
        }
    )


@asset(
    group_name="bronze_upload",
    deps=[crawled_data_file],
    kinds={"python", "r2"},
    description="upload_data_batches(): the crawled data file(s) -> gzip batches in R2 (<prefix>/raw/).",
)
def raw_data_in_r2(context: AssetExecutionContext, config: RawUploadConfig) -> MaterializeResult:
    if config.data_file:
        add_pending_file(config.data_file, out=_output_dir())
    files = _files_for_upload(config.data_file)
    if not files:
        return _nothing_to_do(context, "raw_data_in_r2")
    totals: dict[str, int] = {}
    try:
        with _r2_logs_to_dagster(context):
            for path in files:
                for key, value in upload_data_batches(path, limit=config.limit, workers=config.workers).items():
                    totals[key] = totals.get(key, 0) + value
    except R2PipelineError as exc:
        raise _as_failure(exc) from exc
    set_stage("raw", out=_output_dir(), files=len(files), **totals)
    return MaterializeResult(metadata={"files": len(files), **{f"batches_{k}": v for k, v in totals.items()}})


@asset(
    group_name="bronze_upload",
    deps=[raw_data_in_r2],
    pool=POSTGRES_POOL,
    kinds={"python", "postgres"},
    description="load_medicines_to_postgres(): the crawled data file(s) -> medicines table in Postgres.",
)
def medicines_in_postgres(context: AssetExecutionContext, config: RawUploadConfig) -> MaterializeResult:
    files = _files_for_upload(config.data_file)
    if not files:
        return _nothing_to_do(context, "medicines_in_postgres")
    totals: dict[str, int] = {}
    try:
        with _r2_logs_to_dagster(context):
            for path in files:
                for key, value in load_medicines_to_postgres(path, limit=config.limit).items():
                    totals[key] = totals.get(key, 0) + value
    except R2PipelineError as exc:
        raise _as_failure(exc) from exc
    if totals.get("failed"):
        context.log.warning("%d records could not be saved (see the warnings above).", totals["failed"])
    set_stage("postgres", out=_output_dir(), files=len(files), **totals)
    return MaterializeResult(metadata={f"medicines_{k}": v for k, v in totals.items()})


@asset(
    group_name="bronze_upload",
    deps=[medicines_in_postgres],
    pool=POSTGRES_POOL,
    kinds={"python", "r2"},
    description="backfill_images(): product images -> R2 (<prefix>/images/) and image_key in Postgres.",
)
def images_in_r2(context: AssetExecutionContext, config: ImageBackfillConfig) -> MaterializeResult:
    if not cycle_pending_files(_output_dir()):
        return _nothing_to_do(context, "images_in_r2")
    try:
        with _r2_logs_to_dagster(context):
            stats = backfill_images(config.limit, config.workers)
    except R2PipelineError as exc:
        raise _as_failure(exc) from exc
    set_stage("images", out=_output_dir(), **stats)
    return MaterializeResult(metadata={f"images_{k}": v for k, v in stats.items()})


@asset(
    group_name="bronze_upload",
    deps=[raw_data_in_r2, images_in_r2],
    kinds={"python", "r2"},
    description=(
        "repartition_raw(): <prefix>/raw/ -> <prefix>/partitions/part_01..part_10.json (adds image_key), then closes "
        "the cycle. Triggers Silver."
    ),
)
def partitions_in_r2(context: AssetExecutionContext, r2: R2Resource) -> MaterializeResult:
    out = _output_dir()
    if not cycle_pending_files(out):
        finish_cycle(out)
        _backup_file_to_r2(out / "cycle_state.json", r2, "cycle_state.json")
        return _nothing_to_do(context, "partitions_in_r2")
    try:
        with _r2_logs_to_dagster(context):
            uploaded = repartition_raw()
    except R2PipelineError as exc:
        raise _as_failure(exc) from exc
    set_stage("partitions", out=out, uploaded=bool(uploaded))
    finish_cycle(out)
    _backup_file_to_r2(out / "cycle_state.json", r2, "cycle_state.json")
    context.log.info("Cycle finished. Silver starts when R2 shows the new partition files.")
    return MaterializeResult(metadata={"partitions_uploaded": MetadataValue.bool(bool(uploaded))})