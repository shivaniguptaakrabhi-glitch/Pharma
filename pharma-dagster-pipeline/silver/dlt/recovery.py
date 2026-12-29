"""Pending DLT package ownership tracking, stashing, deliberate abort, and recovery."""

from __future__ import annotations

import hashlib
import json
import logging
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import dlt

logger = logging.getLogger(__name__)
_SAFE_SLUG_RE = re.compile(r"[^A-Za-z0-9_.-]+")


def _source_slug(source_key: str | None) -> str:
    """Derive a collision-resistant filesystem-safe identifier from a source path or S3 URI."""
    if not source_key:
        return "default"
    stem = _SAFE_SLUG_RE.sub("_", Path(source_key.rstrip("/")).stem or "source").strip("_") or "source"
    digest = hashlib.sha1(source_key.encode("utf-8")).hexdigest()[:8]
    return f"{stem}_{digest}"


def _registry_path(pipelines_dir: str | Path) -> Path:
    return Path(pipelines_dir) / ".silver_pending_packages.json"


def _load_pending_registry(pipelines_dir: str | Path) -> dict[str, Any]:
    path = _registry_path(pipelines_dir)
    if not path.exists():
        return {"active": None, "deferred": {}}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            data.setdefault("active", None)
            data.setdefault("deferred", {})
            return data
    except (OSError, json.JSONDecodeError):
        pass
    return {"active": None, "deferred": {}}


def _save_pending_registry(pipelines_dir: str | Path, data: dict[str, Any]) -> None:
    path = _registry_path(pipelines_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")
    tmp.replace(path)


def _is_real_pipeline(pipeline: Any) -> bool:
    return isinstance(getattr(pipeline, "working_dir", None), (str, Path)) and isinstance(
        getattr(pipeline, "pipelines_dir", None), (str, Path)
    )


def _pending_load_ids(pipeline: Any) -> list[str]:
    list_ext = getattr(pipeline, "list_extracted_load_packages", None)
    list_norm = getattr(pipeline, "list_normalized_load_packages", None)
    ext_pkgs = list(list_ext()) if callable(list_ext) else []
    norm_pkgs = list(list_norm()) if callable(list_norm) else []
    return sorted({str(p) for p in (*ext_pkgs, *norm_pkgs)})


def _abort_pending_packages(pipeline: Any) -> None:
    """Safely abort pending dlt packages (using abort_packages when supported)."""
    abort_fn = getattr(pipeline, "abort_packages", None)
    if callable(abort_fn):
        abort_fn()
        return
    drop_fn = getattr(pipeline, "drop_pending_packages", None)
    if callable(drop_fn):
        drop_fn()


def _has_pending_packages(pipeline: Any) -> bool:
    """Check whether pipeline has pending extracted/normalized packages without tripping mocks."""
    return bool(_pending_load_ids(pipeline))


def _stash_pending_package_dirs(
    pipeline: Any,
    pipelines_dir: str | Path,
    entry: dict[str, Any],
    load_ids: list[str],
) -> list[str]:
    """Copy pending extracted/normalized dlt package dirs into a per-source recovery directory."""
    if not _is_real_pipeline(pipeline) or not load_ids:
        return []
    working_dir = Path(pipeline.working_dir)
    slug = _source_slug(entry.get("source_key"))
    recovery_root = Path(pipelines_dir) / ".silver_recovery" / slug
    stashed_dirs: list[str] = []
    for lid in load_ids:
        for stage_rel in (
            Path("load") / "normalized" / lid,
            Path("load") / "new_packages" / lid,
            Path("normalize") / "extracted" / lid,
        ):
            src_dir = working_dir / stage_rel
            if src_dir.exists():
                dst_dir = recovery_root / lid / stage_rel
                dst_dir.parent.mkdir(parents=True, exist_ok=True)
                if dst_dir.exists():
                    shutil.rmtree(dst_dir, ignore_errors=True)
                shutil.copytree(src_dir, dst_dir)
                stashed_dirs.append(str(recovery_root / lid))
    return sorted(set(stashed_dirs))


def _remove_stashed_dirs(entry: dict[str, Any]) -> None:
    for raw_dir in entry.get("stashed_dirs", []) or []:
        p = Path(raw_dir)
        if p.exists():
            shutil.rmtree(p, ignore_errors=True)
        if p.parent.exists() and not any(p.parent.iterdir()):
            p.parent.rmdir()


def prepare_pending_packages(
    pipeline: Any,
    pipelines_dir: str | Path,
    source_key: str | None,
    active_meta: dict[str, Any],
    stats: dict[str, Any],
) -> bool:
    """Inspect existing pending packages; preserve foreign-source packages before starting a new run."""
    real_pipeline = _is_real_pipeline(pipeline)
    pending_ids = _pending_load_ids(pipeline)

    if real_pipeline:
        reg = _load_pending_registry(pipelines_dir)
        if pending_ids:
            active_entry = reg.get("active")
            owner_key = active_entry.get("source_key") if isinstance(active_entry, dict) else None
            if owner_key and owner_key != source_key:
                stashed_dirs = _stash_pending_package_dirs(pipeline, pipelines_dir, active_entry, pending_ids)
                deferred_entry = dict(active_entry)
                deferred_entry.update(
                    {
                        "load_ids": pending_ids,
                        "stashed_dirs": stashed_dirs,
                        "deferred_at": datetime.now(timezone.utc).isoformat(),
                        "deferred_by": source_key,
                        "status": "deferred",
                    }
                )
                reg.setdefault("deferred", {})[owner_key] = deferred_entry
                stats["deferred_pending_sources"].append(owner_key)
                logger.warning(
                    "Preserved pending dlt packages %s from originating source '%s' into recovery store before running '%s'.",
                    pending_ids,
                    owner_key,
                    source_key,
                )
            else:
                logger.warning(
                    "Aborting pending dlt packages %s for originating source '%s' before retry.",
                    pending_ids,
                    owner_key or source_key,
                )
            _abort_pending_packages(pipeline)
            reg["active"] = None
            _save_pending_registry(pipelines_dir, reg)

        reg["active"] = dict(active_meta, started_at=datetime.now(timezone.utc).isoformat(), status="pending")
        _save_pending_registry(pipelines_dir, reg)
    elif pending_ids:
        logger.warning("Aborting pending dlt packages from a previous failed run before loading %s", source_key)
        _abort_pending_packages(pipeline)

    return real_pipeline


def clear_active_pending(pipelines_dir: str | Path) -> None:
    """Clear only the active pending slot after a pre-load abort (e.g. quality gate or client error)."""
    reg = _load_pending_registry(pipelines_dir)
    reg["active"] = None
    _save_pending_registry(pipelines_dir, reg)


def mark_pending_failure(pipelines_dir: str | Path, pipeline: Any, exc: BaseException) -> None:
    """Record failed pending load_ids against the originating active run for recovery."""
    reg = _load_pending_registry(pipelines_dir)
    if isinstance(reg.get("active"), dict):
        reg["active"]["load_ids"] = _pending_load_ids(pipeline)
        reg["active"]["status"] = "failed"
        reg["active"]["error"] = str(exc)
        _save_pending_registry(pipelines_dir, reg)


def mark_run_completed(pipelines_dir: str | Path, source_key: str | None) -> None:
    """Clear active/deferred entries and recovery directories once source_key loads cleanly."""
    reg = _load_pending_registry(pipelines_dir)
    if isinstance(reg.get("active"), dict) and reg["active"].get("source_key") == source_key:
        reg["active"] = None
    deferred = reg.get("deferred") or {}
    if source_key in deferred:
        _remove_stashed_dirs(deferred.pop(source_key))
    reg["deferred"] = deferred
    _save_pending_registry(pipelines_dir, reg)


def list_pending_sources(
    pipelines_dir: str | Path,
    pipeline_name: str = "tata_1mg_silver",
) -> list[dict[str, Any]]:
    """Return pending or deferred sources associated with their originating partition/file."""
    pdir = Path(pipelines_dir)
    reg = _load_pending_registry(pdir)
    out: list[dict[str, Any]] = []
    active = reg.get("active")
    if isinstance(active, dict) and active.get("source_key"):
        pending_ids: list[str] = []
        try:
            pl = dlt.attach(pipeline_name=pipeline_name, pipelines_dir=str(pdir))
            pending_ids = _pending_load_ids(pl)
        except Exception:
            pending_ids = list(active.get("load_ids") or [])
        if pending_ids or active.get("status") == "failed":
            item = dict(active)
            item["load_ids"] = pending_ids or list(active.get("load_ids") or [])
            item.setdefault("status", "pending")
            out.append(item)
    for src_key in sorted(reg.get("deferred", {})):
        item = dict(reg["deferred"][src_key])
        item.setdefault("status", "deferred")
        out.append(item)
    return out


def abort_pending_source(
    pipelines_dir: str | Path,
    *,
    source_key: str | None = None,
    abort_all: bool = False,
    pipeline_name: str = "tata_1mg_silver",
) -> int:
    """Deliberately discard pending/deferred state for a specific source_key (or explicit abort_all=True)."""
    if not source_key and not abort_all:
        raise ValueError("Specify source_key or set abort_all=True to deliberately abort pending packages.")
    pdir = Path(pipelines_dir)
    reg = _load_pending_registry(pdir)
    aborted = 0

    active = reg.get("active")
    if isinstance(active, dict) and (abort_all or active.get("source_key") == source_key):
        try:
            pl = dlt.attach(pipeline_name=pipeline_name, pipelines_dir=str(pdir))
            if _pending_load_ids(pl):
                _abort_pending_packages(pl)
        except Exception:
            pass
        reg["active"] = None
        aborted += 1

    deferred = dict(reg.get("deferred") or {})
    targets = list(deferred.keys()) if abort_all else ([source_key] if source_key in deferred else [])
    for key in targets:
        _remove_stashed_dirs(deferred[key])
        deferred.pop(key, None)
        aborted += 1
    reg["deferred"] = deferred
    _save_pending_registry(pdir, reg)
    return aborted


def recover_pending_source(
    pipelines_dir: str | Path,
    *,
    source_key: str | None = None,
    pg_dsn: str | None = None,
    destination: Any = "postgres",
    max_error_rate: float | None = 0.05,
    hash_chunk_size: int = 2000,
    loader_file_format: str | None = None,
    s3_client: Any = None,
    run_loader_fn: Callable[..., dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Deliberately recover and reprocess pending or deferred sources from their originating partition."""
    if run_loader_fn is None:
        from silver.dlt.dlt_loader import run_dlt_silver

        run_loader_fn = run_dlt_silver

    pdir = Path(pipelines_dir)
    pending = list_pending_sources(pdir)
    if source_key is not None:
        pending = [item for item in pending if item.get("source_key") == source_key]
    results: list[dict[str, Any]] = []
    for entry in pending:
        input_path = Path(entry["input_path"]) if entry.get("input_path") else None
        stats = run_loader_fn(
            s3_bucket=entry.get("s3_bucket"),
            s3_key=entry.get("s3_key"),
            input_path=input_path,
            s3_image_prefix=entry.get("s3_image_prefix"),
            errors_path=Path(entry["errors_path"]) if entry.get("errors_path") else None,
            dataset_name=entry.get("dataset_name", "pharma"),
            pg_dsn=pg_dsn,
            input_fmt=entry.get("input_fmt", "auto"),
            hash_chunk_size=hash_chunk_size,
            destination=destination,
            pipelines_dir=str(pdir),
            public_base_url=entry.get("public_base_url"),
            max_error_rate=max_error_rate,
            loader_file_format=loader_file_format,
            s3_client=s3_client,
        )
        results.append(stats)
    return results
