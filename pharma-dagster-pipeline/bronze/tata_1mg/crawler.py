"""Resumable async Tata 1mg crawler consuming filtered URLs directly from mapper.py."""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import logging
import sqlite3
import time
import zlib
from pathlib import Path
from typing import Any, Iterable, TextIO
from urllib.parse import urlparse
import logging
import httpx
import ssl

from bronze.tata_1mg.extractor import extract_1mg_record
from bronze.tata_1mg.mapper import load_urls_from_txt, map_required_urls

logging.getLogger("httpx").setLevel(logging.CRITICAL)
logging.getLogger("httpcore").setLevel(logging.CRITICAL)

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}
logger = logging.getLogger(__name__)


def init_state_db(db_path: Path) -> sqlite3.Connection:
    """Initialize SQLite progress tracker for resumable crawling (recreates if corrupted)."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    for attempt in range(2):
        conn = sqlite3.connect(db_path)
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS crawl_status (
                    url TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    http_status INTEGER,
                    updated_at REAL NOT NULL
                )
                """
            )
            conn.commit()
            return conn
        except sqlite3.DatabaseError:
            conn.close()
            if attempt == 0:
                db_path.unlink(missing_ok=True)
                continue
            raise
    raise RuntimeError(f"Unable to initialize SQLite state DB: {db_path}")


def seed_state_from_urls(db_path: Path, urls: Iterable[str]) -> int:
    """Record already-crawled URLs as 'ok' in SQLite (idempotent via INSERT OR IGNORE)."""
    conn = init_state_db(db_path)
    now_ts = time.time()
    inserted = 0
    try:
        batch = [(u.strip(), "ok", 200, now_ts) for u in urls if u and str(u).strip()]
        if batch:
            before = conn.total_changes
            conn.executemany(
                "INSERT OR IGNORE INTO crawl_status (url, status, http_status, updated_at) VALUES (?, ?, ?, ?)",
                batch,
            )
            inserted = conn.total_changes - before
            conn.commit()
    finally:
        conn.close()
    return inserted


def count_ok_urls(db_path: Path) -> int:
    """Return number of URLs currently marked 'ok' in SQLite checkpoint."""
    if not db_path.exists():
        return 0
    try:
        conn = init_state_db(db_path)
    except sqlite3.DatabaseError:
        return 0
    try:
        row = conn.execute("SELECT COUNT(*) FROM crawl_status WHERE status = 'ok'").fetchone()
        return int(row[0]) if row else 0
    except sqlite3.DatabaseError:
        return 0
    finally:
        conn.close()


def seed_state_from_output_file(db_path: Path, output_path: Path, *, fmt: str = "auto") -> int:
    """Populate SQLite 'ok' checkpoints from existing JSON/JSONL records' source_url values."""
    if not output_path.exists() or output_path.stat().st_size <= 2:
        return 0
    from silver.normalization.normalize import iter_local_records

    try:
        urls = [
            str(rec.get("source_url") or "").strip()
            for rec in iter_local_records(output_path, fmt=fmt)
            if isinstance(rec, dict) and rec.get("source_url")
        ]
    except Exception:
        return 0
    return seed_state_from_urls(db_path, urls)


def filter_pending_urls(urls: list[str], conn: sqlite3.Connection, limit: int | None) -> list[str]:
    """Skip URLs already marked 'ok' in SQLite and apply optional limit."""
    done = {
        row[0]
        for row in conn.execute("SELECT url FROM crawl_status WHERE status = 'ok'")
    }
    pending: list[str] = []
    for url in urls:
        if not url or url in done:
            continue
        pending.append(url)
        if limit is not None and len(pending) >= limit:
            break
    return pending


async def download_image_if_requested(
    client: httpx.AsyncClient,
    record: dict,
    images_dir: Path | None,
) -> None:
    """Optionally download primary unwatermarked product image to images_dir."""
    if images_dir is None:
        return
    img_url = record.get("product_image_url")
    med_id = record.get("medicine_id")
    if not img_url or not med_id:
        return
    ext = Path(urlparse(img_url).path).suffix.lower()
    if ext not in (".jpg", ".jpeg", ".png", ".webp"):
        ext = ".jpg"
    target = images_dir / f"{med_id}{ext}"
    if target.exists() and target.stat().st_size > 0:
        record["local_image_path"] = str(target)
        return
    try:
        resp = await client.get(img_url, follow_redirects=True)
        if resp.status_code == 200 and resp.headers.get("content-type", "").startswith("image/") and resp.content:
            target.write_bytes(resp.content)
            record["local_image_path"] = str(target)
    except httpx.HTTPError:
        pass


def save_raw_html_if_requested(
    html_dir: Path | None,
    record: dict,
    html_text: str,
) -> Path | None:
    """Persist gzip-compressed raw HTML keyed by medicine_id when --save-html is enabled."""
    if html_dir is None:
        return None
    med_id = record.get("medicine_id")
    if not med_id or not html_text:
        return None
    html_dir.mkdir(parents=True, exist_ok=True)
    target = html_dir / f"{med_id}.html.gz"
    with gzip.open(target, "wb") as gz:
        gz.write(html_text.encode("utf-8"))
    return target


async def fetch_and_extract(
    client: httpx.AsyncClient,
    url: str,
    retries: int = 3,
    delay: float = 0.0,
    images_dir: Path | None = None,
    html_dir: Path | None = None,
) -> tuple[str, str, int | None, dict | None]:
    """Fetch one URL with retries and extract pruned Tata 1mg schema dict."""
    if delay > 0:
        await asyncio.sleep(delay)

    last_status: int | None = None
    for attempt in range(retries):
        try:
            resp = await client.get(url, follow_redirects=True)
            last_status = resp.status_code

            if resp.status_code == 200:
                text = resp.text
                if "cf-turnstile" in text or "g-recaptcha" in text:
                    return url, "blocked_captcha", resp.status_code, None
                record = extract_1mg_record(url, text)
                if record is not None:
                    await download_image_if_requested(client, record, images_dir)
                    save_raw_html_if_requested(html_dir, record, text)
                    return url, "ok", resp.status_code, record
                return url, "parse_empty", resp.status_code, None

            if resp.status_code in (404, 410):
                return url, "not_found", resp.status_code, None

            if resp.status_code in (429, 500, 502, 503, 504):
                await asyncio.sleep(min(2.0 * (2**attempt), 15.0))
                continue

            return url, f"http_{resp.status_code}", resp.status_code, None

        except (httpx.HTTPError, ssl.SSLError) as e:
            logger.warning("Request failed for %s: %s", url, e)
            await asyncio.sleep(min(1.5 * (2**attempt), 10.0))

    return url, "failed", last_status, None


class CombinedWriter:
    """Stream extracted records into a single combined JSON array or JSONL file."""

    def __init__(self, output_path: Path, fmt: str = "json") -> None:
        self.output_path = output_path
        self.fmt = fmt
        self.has_items = False
        self._fp: TextIO | None = None
        self.output_path.parent.mkdir(parents=True, exist_ok=True)

        if self.fmt == "jsonl":
            self._fp = self.output_path.open("a", encoding="utf-8")
            return

        # Streaming resumable JSON array: "[" ... "\n]" (also repairs unclosed array after abrupt crash)
        if self.output_path.exists() and self.output_path.stat().st_size > 0:
            with self.output_path.open("rb+") as bf:
                size = self.output_path.stat().st_size
                head = bf.read(64).lstrip()
                start_pos = max(0, size - 64)
                bf.seek(start_pos)
                tail = bf.read().rstrip()
                if tail.endswith(b"]"):
                    cut_pos = start_pos + len(tail) - 1
                    bf.seek(cut_pos)
                    bf.truncate()
                    self.has_items = cut_pos > 2 or tail[:-1].strip() != b"["
                elif start_pos == 0 and tail == b"[":
                    self.has_items = False
                elif head.startswith(b"[") and tail.endswith((b"}", b",")):
                    if tail.endswith(b","):
                        bf.seek(start_pos + len(tail) - 1)
                        bf.truncate()
                    self.has_items = True
                else:
                    raise ValueError(f"Cannot resume non-JSON-array file: {self.output_path}")
            self._fp = self.output_path.open("a", encoding="utf-8")
        else:
            self._fp = self.output_path.open("w", encoding="utf-8")
            self._fp.write("[\n")
            self.has_items = False

    def write(self, record: dict) -> None:
        assert self._fp is not None
        line = json.dumps(record, ensure_ascii=False)
        if self.fmt == "jsonl":
            self._fp.write(line + "\n")
            return
        if self.has_items:
            self._fp.write(",\n")
        self._fp.write(line)
        self.has_items = True

    def flush(self) -> None:
        if self._fp is not None:
            self._fp.flush()

    def close(self) -> None:
        if self._fp is not None:
            if self.fmt == "json":
                self._fp.write("\n]\n" if self.has_items else "]\n")
            self._fp.close()
            self._fp = None


async def run_urls(
    urls: list[str],
    output_path: Path,
    state_db: Path,
    concurrency: int,
    limit: int | None,
    delay: float,
    retries: int,
    fmt: str,
    images_dir: Path | None = None,
    html_dir: Path | None = None,
) -> dict[str, Any]:
    """Run resumable async crawl over an in-memory list of mapped URLs."""
    if output_path.exists() and output_path.stat().st_size > 2 and count_ok_urls(state_db) == 0:
        seeded = seed_state_from_output_file(state_db, output_path, fmt=fmt)
        if seeded:
            logger.info("Seeded %d already-crawled URLs into %s from %s", seeded, state_db, output_path)
    conn = init_state_db(state_db)
    pending = filter_pending_urls(urls, conn, limit)
    if not pending:
        logger.info("No pending URLs to crawl.")
        conn.close()
        return {
            "total_urls": len(urls),
            "pending_urls": 0,
            "ok": 0,
            "other": 0,
            "blocked_captcha": False,
        }

    if images_dir is not None:
        images_dir.mkdir(parents=True, exist_ok=True)
    if html_dir is not None:
        html_dir.mkdir(parents=True, exist_ok=True)
    logger.info("Pending URLs: %d | concurrency=%d | format=%s | output=%s", len(pending), concurrency, fmt, output_path)
    sem = asyncio.Semaphore(concurrency)
    counts = {"ok": 0, "other": 0}
    blocked_captcha = False
    start = time.monotonic()
    writer = CombinedWriter(output_path, fmt=fmt)

    limits = httpx.Limits(max_connections=concurrency * 2, max_keepalive_connections=concurrency)
    try:
        async with httpx.AsyncClient(headers=DEFAULT_HEADERS, timeout=20.0, limits=limits) as client:

            async def worker(target_url: str) -> tuple[str, str, int | None, dict | None]:
                async with sem:
                    return await fetch_and_extract(
                        client,
                        target_url,
                        retries=retries,
                        delay=delay,
                        images_dir=images_dir,
                        html_dir=html_dir,
                    )

            batch_size = max(concurrency * 10, 50)
            for i in range(0, len(pending), batch_size):
                chunk = pending[i : i + batch_size]
                results = await asyncio.gather(*(worker(u) for u in chunk), return_exceptions= True, )
                now_ts = time.time()

                for res in results:
                    if isinstance(res,Exception):
                        logger.warning("Worker exception: %s", res)
                        counts["other"] +=1
                        continue
                    u, status, code, record = res
                    conn.execute(
                        "INSERT OR REPLACE INTO crawl_status (url, status, http_status, updated_at) VALUES (?, ?, ?, ?)",
                        (u, status, code, now_ts),
                    )
                    if status == "ok" and record is not None:
                        writer.write(record)
                        counts["ok"] += 1
                    else:
                        counts["other"] += 1
                        if status == "blocked_captcha":
                            blocked_captcha = True
                            logger.warning("Stopped: anti-bot/CAPTCHA detected on %s", u)
                            conn.commit()
                            return {
                                "total_urls": len(urls),
                                "pending_urls": len(pending),
                                "ok": counts["ok"],
                                "other": counts["other"],
                                "blocked_captcha": True,
                            }

                writer.flush()
                conn.commit()
                elapsed = max(time.monotonic() - start, 0.001)
                done_total = counts["ok"] + counts["other"]
                logger.info(
                    "Progress: %d/%d | ok=%d | skipped/err=%d | %.1f urls/s",
                    done_total,
                    len(pending),
                    counts["ok"],
                    counts["other"],
                    done_total / elapsed,
                )
    finally:
        writer.close()
        try:
            conn.commit()
        finally:
            conn.close()

    logger.info("Finished: ok=%d, skipped/err=%d", counts["ok"], counts["other"])
    return {
        "total_urls": len(urls),
        "pending_urls": len(pending),
        "ok": counts["ok"],
        "other": counts["other"],
        "blocked_captcha": blocked_captcha,
    }


async def run_mapped_crawl(
    output_path: Path,
    state_db: Path,
    concurrency: int,
    limit: int | None,
    delay: float,
    retries: int,
    fmt: str,
    images_dir: Path | None = None,
    html_dir: Path | None = None,
    map_source: str = "sitemap+cc+wayback+robots+feed+homepage",
    map_concurrency: int = 10,
    map_timeout: int = 1800,
    shard_index: int | None = None,
    total_shards: int | None = None,
    partition_index: int = 1,
    total_partitions: int = 1,
    urls: list[str] | None = None,
) -> dict[str, Any]:
    """Map and filter Tata 1mg URLs via DomainMapper (or reuse supplied URLs), partition, and crawl."""
    if shard_index is not None:
        partition_index = shard_index
    if total_shards is not None:
        total_partitions = total_shards
    if total_partitions < 1 or not (1 <= partition_index <= total_partitions):
        raise ValueError(
            f"Invalid partition configuration: partition_index={partition_index}, total_partitions={total_partitions}"
        )

    if urls is None:
        urls = await map_required_urls(
            domain="1mg.com",
            source=map_source,
            max_urls=-1,
            concurrency=map_concurrency,
            source_timeout=map_timeout,
        )
    if total_partitions > 1:
        target = partition_index - 1
        urls = [u for u in urls if (zlib.crc32(u.encode("utf-8")) % total_partitions) == target]
        logger.info("Partition %d/%d selected %d URLs", partition_index, total_partitions, len(urls))

    return await run_urls(
        urls=urls,
        output_path=output_path,
        state_db=state_db,
        concurrency=concurrency,
        limit=limit,
        delay=delay,
        retries=retries,
        fmt=fmt,
        images_dir=images_dir,
        html_dir=html_dir,
    )


async def run_single(url: str, images_dir: Path | None = None, html_dir: Path | None = None) -> None:
    """Fetch a single URL and print its extracted JSON (omitting empty fields)."""
    if images_dir is not None:
        images_dir.mkdir(parents=True, exist_ok=True)
    if html_dir is not None:
        html_dir.mkdir(parents=True, exist_ok=True)
    async with httpx.AsyncClient(headers=DEFAULT_HEADERS, timeout=20.0) as client:
        _, status, code, record = await fetch_and_extract(client, url, images_dir=images_dir, html_dir=html_dir)
    logger.info("Status: %s (HTTP %s)", status, code)
    if record is not None:
        logger.info(json.dumps(record, indent=2, ensure_ascii=False))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="Tata 1mg combined drugs+generics JSON crawler.")
    parser.add_argument("--url", help="Crawl and print a single Tata 1mg URL.")
    parser.add_argument("--urls-file", type=Path, default=None, help="Optional .txt file of URLs (1 per line) to crawl instead of DomainMapper.")
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--state-db", type=Path, default=None)
    parser.add_argument("--format", choices=("json", "jsonl"), default="json", help="Output single JSON array or JSONL.")
    parser.add_argument(
        "--partition-index",
        "--shard-index",
        dest="partition_index",
        type=int,
        default=1,
        help="1-based partition index when splitting crawl across workers.",
    )
    parser.add_argument(
        "--total-partitions",
        "--total-shards",
        dest="total_partitions",
        type=int,
        default=1,
        help="Total number of deterministic URL partitions (e.g. 10).",
    )
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--limit", type=int, default=None, help="Max URLs to process in this run.")
    parser.add_argument("--delay", type=float, default=0.0, help="Optional per-request delay in seconds.")
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--download-images", action="store_true", help="Also download unwatermarked product images locally.")
    parser.add_argument("--images-dir", type=Path, default=Path("output/images"), help="Directory for downloaded images.")
    parser.add_argument("--save-html", action="store_true", help="Opt-in: save gzip-compressed raw HTML keyed by medicine_id.")
    parser.add_argument("--html-dir", type=Path, default=Path("output/raw"), help="Directory for saved .html.gz files.")
    parser.add_argument("--map-source", default="sitemap+cc+wayback+robots+feed+homepage")
    parser.add_argument("--map-concurrency", type=int, default=10)
    parser.add_argument("--map-timeout", type=int, default=1800)
    args = parser.parse_args()

    images_dir = args.images_dir if args.download_images else None
    html_dir = args.html_dir if args.save_html else None
    if args.total_partitions > 1:
        default_output = Path(f"output/partitions/part_{args.partition_index:02d}.json")
        default_state = Path(f"output/crawl_state_part_{args.partition_index:02d}.sqlite")
    else:
        default_output = Path("output/1mg_data.json")
        default_state = Path("output/crawl_state.sqlite")
    output_path = args.output or default_output
    state_db = args.state_db or default_state

    if args.url:
        asyncio.run(run_single(args.url, images_dir=images_dir, html_dir=html_dir))
    else:
        file_urls = load_urls_from_txt(args.urls_file) if args.urls_file else None
        asyncio.run(
            run_mapped_crawl(
                output_path=output_path,
                state_db=state_db,
                concurrency=args.concurrency,
                limit=args.limit,
                delay=args.delay,
                retries=args.retries,
                fmt=args.format,
                images_dir=images_dir,
                html_dir=html_dir,
                map_source=args.map_source,
                map_concurrency=args.map_concurrency,
                map_timeout=args.map_timeout,
                partition_index=args.partition_index,
                total_partitions=args.total_partitions,
                urls=file_urls,
            )
        )


if __name__ == "__main__":
    main()