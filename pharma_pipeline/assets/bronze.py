"""Bronze-stage Dagster assets: map Tata 1mg URLs once, crawl deterministic partitions, and upload to R2."""

import asyncio
import json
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

from bronze.crawler import count_ok_urls, run_mapped_crawl, seed_state_from_output_file
from bronze.mapper import (
    DEFAULT_CONCURRENCY,
    DEFAULT_MAX_URLS,
    DEFAULT_SOURCE,
    DEFAULT_SOURCE_TIMEOUT,
    TARGET_DOMAIN,
    compute_urls_sha256,
    filter_mapped_urls,
    load_urls_from_txt,
    map_required_urls,
    parse_urls_txt,
    write_urls_txt,
)
from bronze.r2_upload import upload_file_to_s3, upload_images_to_s3, upload_raw_html_to_s3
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
]

_MISSING_R2_CODES = {"404", "NoSuchKey", "NotFound", "NoSuchBucket"}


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


class BronzeMapConfig(Config):
    """Configuration for DomainMapper URL discovery and .txt URL manifest syncing."""

    domain: str = TARGET_DOMAIN
    source: str = DEFAULT_SOURCE
    max_urls: int = DEFAULT_MAX_URLS
    concurrency: int = DEFAULT_CONCURRENCY
    source_timeout: int = DEFAULT_SOURCE_TIMEOUT
    upload_to_r2: bool = True
    scan_live: bool = True
    read_urls_file: bool = True
    urls_file_path: str = ""
    merge_existing_manifest: bool = True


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
    description="Discovers Tata 1mg /drugs/ & /generics/ URLs and syncs mapped_urls.json + urls.txt.",
)
def bronze_mapped_urls(
    context: AssetExecutionContext,
    config: BronzeMapConfig,
    r2: R2Resource,
) -> MaterializeResult:
    out = _output_dir()
    urls_txt_path = Path(config.urls_file_path) if config.urls_file_path.strip() else (out / "urls.txt")
    combined_urls: list[str] = []

    if config.scan_live:
        combined_urls.extend(
            asyncio.run(
                map_required_urls(
                    domain=config.domain,
                    source=config.source,
                    max_urls=config.max_urls,
                    concurrency=config.concurrency,
                    source_timeout=config.source_timeout,
                )
            )
        )

    s3 = r2.get_client() if config.upload_to_r2 else None

    if config.read_urls_file:
        combined_urls.extend(load_urls_from_txt(urls_txt_path))
        if s3 is not None:
            try:
                obj = s3.get_object(Bucket=r2.bucket_name, Key=r2.urls_txt_key())
                body = obj["Body"]
                try:
                    combined_urls.extend(parse_urls_txt(body.read().decode("utf-8", errors="ignore")))
                finally:
                    body.close()
            except botocore.exceptions.ClientError as exc:
                code = str(exc.response.get("Error", {}).get("Code", ""))
                if code not in _MISSING_R2_CODES:
                    raise

    if config.merge_existing_manifest:
        existing_urls, _, _ = _load_cached_mapped_urls(out, r2) if s3 is not None else (None, None, "")
        if existing_urls:
            combined_urls.extend(existing_urls)
        elif (out / "mapped_urls.json").exists():
            raw_local = json.loads((out / "mapped_urls.json").read_text(encoding="utf-8"))
            local_urls, _ = _parse_mapped_payload(raw_local)
            combined_urls.extend(local_urls)

    urls = filter_mapped_urls(combined_urls)
    if not urls and not config.scan_live:
        raise Failure(
            f"No valid /drugs/ or /generics/ URLs found in {urls_txt_path} (or R2 {r2.urls_txt_key()}).",
            allow_retries=False,
        )

    cycle_id = uuid.uuid4().hex[:12]
    mapped_at = datetime.now(timezone.utc).isoformat()
    urls_sha256 = compute_urls_sha256(urls)

    manifest_path = out / "mapped_urls.json"
    _atomic_write_json(
        manifest_path,
        {
            "cycle_id": cycle_id,
            "mapped_at": mapped_at,
            "domain": config.domain,
            "urls_sha256": urls_sha256,
            "urls": urls,
        },
    )
    write_urls_txt(urls_txt_path, urls)

    drugs_count = sum(1 for u in urls if urlparse(u).path.strip("/").startswith("drugs/"))
    generics_count = sum(1 for u in urls if urlparse(u).path.strip("/").startswith("generics/"))

    r2_key = ""
    r2_urls_txt_key = ""
    if s3 is not None:
        r2_key = r2.mapped_urls_key()
        upload_file_to_s3(manifest_path, r2.bucket_name, r2_key, s3_client=s3)
        r2_urls_txt_key = r2.urls_txt_key()
        upload_file_to_s3(urls_txt_path, r2.bucket_name, r2_urls_txt_key, s3_client=s3)

    context.log.info(
        "Mapped %d URLs (drugs=%d, generics=%d, cycle=%s, sha256=%s)",
        len(urls),
        drugs_count,
        generics_count,
        cycle_id,
        urls_sha256[:12],
    )
    return MaterializeResult(
        metadata={
            "cycle_id": MetadataValue.text(cycle_id),
            "mapped_at": MetadataValue.text(mapped_at),
            "total_urls": len(urls),
            "drugs_urls": drugs_count,
            "generics_urls": generics_count,
            "urls_sha256": MetadataValue.text(urls_sha256),
            "local_path": MetadataValue.text(str(manifest_path)),
            "urls_txt_path": MetadataValue.text(str(urls_txt_path)),
            "r2_key": MetadataValue.text(r2_key),
            "r2_urls_txt_key": MetadataValue.text(r2_urls_txt_key),
        }
    )


def _download_r2_to_file(s3: Any, bucket: str, key: str, dest: Path) -> bool:
    """Atomically download an R2 object to `dest`, returning False if the key does not exist."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=dest.parent, prefix=f".{dest.stem}_", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        try:
            with os.fdopen(fd, "wb") as fp:
                s3.download_fileobj(bucket, key, fp)
        except botocore.exceptions.ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in _MISSING_R2_CODES:
                return False
            raise
        os.replace(tmp_path, dest)
        return True
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)


def _restore_partition_checkpoint(
    context: AssetExecutionContext,
    r2: R2Resource,
    shard_id: str,
    output_path: Path,
    state_db: Path,
    *,
    fmt: str,
    use_r2: bool,
) -> tuple[bool, int]:
    """Restore existing R2/local partition JSON + SQLite checkpoint so partial/2.1L data is never overwritten."""
    r2_existed = False
    if use_r2:
        s3 = r2.get_client()
        if not state_db.exists():
            if _download_r2_to_file(s3, r2.bucket_name, r2.checkpoint_key(shard_id), state_db):
                context.log.info("Restored SQLite crawl checkpoint from R2 for %s", shard_id)

        r2_key = f"{r2.partitions_prefix()}{output_path.name}"
        try:
            head = s3.head_object(Bucket=r2.bucket_name, Key=r2_key)
            r2_existed = True
            r2_size = int(head.get("ContentLength") or 0)
            local_size = output_path.stat().st_size if output_path.exists() else 0
            if (not output_path.exists() or r2_size > local_size) and r2_size > 0:
                if _download_r2_to_file(s3, r2.bucket_name, r2_key, output_path):
                    seeded = seed_state_from_output_file(state_db, output_path, fmt=fmt)
                    context.log.info(
                        "Restored existing R2 partition %s (%d bytes, seeded %d URLs) to preserve crawled data.",
                        r2_key,
                        r2_size,
                        seeded,
                    )
        except botocore.exceptions.ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code not in _MISSING_R2_CODES:
                raise

    if output_path.exists() and output_path.stat().st_size > 2 and count_ok_urls(state_db) == 0:
        seeded = seed_state_from_output_file(state_db, output_path, fmt=fmt)
        if seeded:
            context.log.info("Seeded %d already-crawled URLs into %s from local %s", seeded, state_db, output_path.name)

    pre_crawl_size = output_path.stat().st_size if output_path.exists() else 0
    return r2_existed, pre_crawl_size


def _persist_checkpoint_and_outputs(
    r2: R2Resource,
    shard_id: str,
    output_path: Path,
    state_db: Path,
    images_dir: Path | None,
    html_dir: Path | None,
    *,
    upload_json: bool,
) -> tuple[str, str, int, int]:
    """Upload SQLite checkpoint (always if present) and partition outputs to R2."""
    s3 = r2.get_client()
    if state_db.exists():
        upload_file_to_s3(state_db, r2.bucket_name, r2.checkpoint_key(shard_id), s3_client=s3)

    r2_key = ""
    r2_etag = ""
    images_uploaded = 0
    raw_uploaded = 0
    if upload_json and output_path.exists():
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
    return r2_key, r2_etag, images_uploaded, raw_uploaded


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
        context.log.info("Resetting crawl checkpoint/output for %s (cycle=%s, previous=%s)", shard_id, cycle_id, recorded_cycle)
        state_db.unlink(missing_ok=True)
        output_path.unlink(missing_ok=True)
    if cycle_id is not None:
        cycle_marker.parent.mkdir(parents=True, exist_ok=True)
        cycle_marker.write_text(cycle_id, encoding="utf-8")

    r2_existed = False
    pre_crawl_size = output_path.stat().st_size if output_path.exists() else 0
    if not should_reset:
        r2_existed, pre_crawl_size = _restore_partition_checkpoint(
            context,
            r2,
            shard_id,
            output_path,
            state_db,
            fmt=config.fmt,
            use_r2=config.upload_to_r2,
        )

    stats: dict[str, Any] | None = None
    try:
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
    finally:
        # Even if interrupted/aborted mid-crawl, save SQLite checkpoint + any newly crawled JSON records to R2.
        if config.upload_to_r2 and (stats is None or stats.get("blocked_captcha")):
            cur_size = output_path.stat().st_size if output_path.exists() else 0
            grew = output_path.exists() and (not r2_existed or cur_size > pre_crawl_size or bool(stats and stats.get("ok", 0) > 0))
            try:
                _persist_checkpoint_and_outputs(
                    r2,
                    shard_id,
                    output_path,
                    state_db,
                    images_dir,
                    html_dir,
                    upload_json=grew,
                )
            except Exception as persist_exc:
                context.log.warning("Failed to persist partial checkpoint to R2: %s", persist_exc)

    assert stats is not None
    if stats.get("blocked_captcha"):
        raise Failure(
            f"Partition {shard_id}: crawl stopped on anti-bot/CAPTCHA challenge; SQLite & partial progress checkpointed.",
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
    if config.upload_to_r2:
        cur_size = output_path.stat().st_size if output_path.exists() else 0
        upload_json = output_path.exists() and (not r2_existed or stats.get("ok", 0) > 0 or cur_size > pre_crawl_size)
        r2_key, r2_etag, images_uploaded, raw_uploaded = _persist_checkpoint_and_outputs(
            r2,
            shard_id,
            output_path,
            state_db,
            images_dir,
            html_dir,
            upload_json=upload_json,
        )
        if not upload_json and r2_existed:
            r2_key = f"{r2.partitions_prefix()}{output_path.name}"
            head = r2.get_client().head_object(Bucket=r2.bucket_name, Key=r2_key)
            r2_etag = str(head.get("ETag") or "").strip('"')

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
