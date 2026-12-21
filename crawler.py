from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
import time
from pathlib import Path
from typing import TextIO
from urllib.parse import urlparse

import httpx

from extractor import extract_1mg_record

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


def init_state_db(db_path: Path) -> sqlite3.Connection:
    """Initialize SQLite progress tracker for resumable crawling."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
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


def load_pending_urls(input_path: Path, conn: sqlite3.Connection, limit: int | None) -> list[str]:
    """Load URLs from input_path that have not yet succeeded."""
    done = {
        row[0]
        for row in conn.execute("SELECT url FROM crawl_status WHERE status IN('ok', 'not_found')")
    }
    pending: list[str] = []
    with input_path.open("r", encoding="utf-8") as f:
        for line in f:
            url = line.strip()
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


async def fetch_and_extract(
    client: httpx.AsyncClient,
    url: str,
    retries: int = 3,
    delay: float = 0.0,
    images_dir: Path | None = None,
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
                    return url, "ok", resp.status_code, record
                return url, "parse_empty", resp.status_code, None

            if resp.status_code in (404, 410):
                return url, "not_found", resp.status_code, None

            if resp.status_code in (429, 500, 502, 503, 504):
                await asyncio.sleep(min(2.0 * (2**attempt), 15.0))
                continue

            return url, f"http_{resp.status_code}", resp.status_code, None

        except httpx.HTTPError:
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

        # Streaming resumable JSON array: "[" ... "\n]"
        if self.output_path.exists() and self.output_path.stat().st_size > 0:
            with self.output_path.open("rb+") as bf:
                size = self.output_path.stat().st_size
                start_pos = max(0, size - 32)
                bf.seek(start_pos)
                tail = bf.read().rstrip()
                if tail.endswith(b"]"):
                    cut_pos = start_pos + len(tail) - 1
                    bf.seek(cut_pos)
                    bf.truncate()
                    self.has_items = cut_pos > 2 or tail[:-1].strip() != b"["
                elif start_pos == 0 and tail == b"[":
                    self.has_items = False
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


async def run_batch(
    input_path: Path,
    output_path: Path,
    state_db: Path,
    concurrency: int,
    limit: int | None,
    delay: float,
    retries: int,
    fmt: str,
    images_dir: Path | None = None,
) -> None:
    """Run resumable async crawl combining all URLs into one output file."""
    conn = init_state_db(state_db)
    pending = load_pending_urls(input_path, conn, limit)
    if not pending:
        print("No pending URLs to crawl.")
        conn.close()
        return

    if images_dir is not None:
        images_dir.mkdir(parents=True, exist_ok=True)
    print(f"Pending URLs: {len(pending)} | concurrency={concurrency} | format={fmt} | output={output_path}")
    sem = asyncio.Semaphore(concurrency)
    counts = {"ok": 0, "other": 0}
    start = time.monotonic()
    writer = CombinedWriter(output_path, fmt=fmt)

    limits = httpx.Limits(max_connections=concurrency * 2, max_keepalive_connections=concurrency)
    try:
        async with httpx.AsyncClient(headers=DEFAULT_HEADERS, timeout=20.0, limits=limits) as client:

            async def worker(target_url: str) -> tuple[str, str, int | None, dict | None]:
                async with sem:
                    return await fetch_and_extract(
                        client, target_url, retries=retries, delay=delay, images_dir=images_dir
                    )

            batch_size = max(concurrency * 10, 50)
            for i in range(0, len(pending), batch_size):
                chunk = pending[i : i + batch_size]
                results = await asyncio.gather(*(worker(u) for u in chunk))
                now_ts = time.time()

                for u, status, code, record in results:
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
                            print(f"Stopped: anti-bot/CAPTCHA detected on {u}")
                            conn.commit()
                            return

                writer.flush()
                conn.commit()
                elapsed = max(time.monotonic() - start, 0.001)
                done_total = counts["ok"] + counts["other"]
                print(
                    f"Progress: {done_total}/{len(pending)} | ok={counts['ok']} | skipped/err={counts['other']} | {done_total / elapsed:.1f} urls/s"
                )
    finally:
        writer.close()
        conn.close()

    print(f"Finished: ok={counts['ok']}, skipped/err={counts['other']}")


async def run_single(url: str, images_dir: Path | None = None) -> None:
    """Fetch a single URL and print its extracted JSON (omitting empty fields)."""
    if images_dir is not None:
        images_dir.mkdir(parents=True, exist_ok=True)
    async with httpx.AsyncClient(headers=DEFAULT_HEADERS, timeout=20.0) as client:
        _, status, code, record = await fetch_and_extract(client, url, images_dir=images_dir)
    print(f"Status: {status} (HTTP {code})")
    if record is not None:
        print(json.dumps(record, indent=2, ensure_ascii=False))


def main() -> None:
    parser = argparse.ArgumentParser(description="Tata 1mg combined drugs+generics JSON crawler.")
    parser.add_argument("--url", help="Crawl and print a single Tata 1mg URL.")
    parser.add_argument("--input", type=Path, default=Path("drug_urls.txt"))
    parser.add_argument("--output", type=Path, default=Path("output/1mg_data.json"))
    parser.add_argument("--state-db", type=Path, default=Path("output/crawl_state.sqlite"))
    parser.add_argument("--format", choices=("json", "jsonl"), default="json", help="Output single JSON array or JSONL.")
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--limit", type=int, default=None, help="Max URLs to process in this run.")
    parser.add_argument("--delay", type=float, default=0.0, help="Optional per-request delay in seconds.")
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--download-images", action="store_true", help="Also download unwatermarked product images locally.")
    parser.add_argument("--images-dir", type=Path, default=Path("output/images"), help="Directory for downloaded images.")
    args = parser.parse_args()

    images_dir = args.images_dir if args.download_images else None

    if args.url:
        asyncio.run(run_single(args.url, images_dir=images_dir))
    else:
        asyncio.run(
            run_batch(
                input_path=args.input,
                output_path=args.output,
                state_db=args.state_db,
                concurrency=args.concurrency,
                limit=args.limit,
                delay=args.delay,
                retries=args.retries,
                fmt=args.format,
                images_dir=images_dir,
            )
        )


if __name__ == "__main__":
    main()