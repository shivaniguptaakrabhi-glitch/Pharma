"""Domain mapper for Tata 1mg that filters required /drugs/ and /generics/ URLs in memory."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import logging
import os
import tempfile
from collections import Counter
from pathlib import Path
from typing import Iterable
from urllib.parse import urlparse

from crawl4ai import DomainMapper, DomainMapperConfig

TARGET_DOMAIN = "1mg.com"
REQUIRED_SECTIONS = ("drugs", "generics")
DEFAULT_SOURCE = "sitemap+cc+wayback+robots+feed+homepage"
DEFAULT_MAX_URLS = -1
DEFAULT_CONCURRENCY = 10
DEFAULT_SOURCE_TIMEOUT = 1800
logger = logging.getLogger(__name__)


def is_required_url(url: str) -> bool:
    """Return True for depth-2 /drugs/* and /generics/* URLs without query parameters."""
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or parsed.query:
        return False
    segs = [s for s in parsed.path.split("/") if s]
    return len(segs) == 2 and segs[0] in REQUIRED_SECTIONS


def filter_mapped_urls(results: list[dict]) -> list[str]:
    """Deduplicate DomainMapper results and keep only /drugs/* and /generics/* URLs."""
    kept: list[str] = []
    seen: set[str] = set()
    for item in results:
        url = (item.get("url") or "").strip() if isinstance(item, dict) else str(item).strip()
        if not url or url in seen or not is_required_url(url):
            continue
        seen.add(url)
        kept.append(url)
    return kept


def parse_urls_txt(text: str) -> list[str]:
    """Parse newline-delimited URL text, skipping blanks/comments and filtering /drugs/ & /generics/."""
    lines = [
        line.strip()
        for line in text.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    return filter_mapped_urls(lines)


def load_urls_from_txt(path: Path) -> list[str]:
    """Read and filter deduplicated /drugs/ & /generics/ URLs from a .txt file."""
    if not path.is_file():
        return []
    return parse_urls_txt(path.read_text(encoding="utf-8", errors="ignore"))


def write_urls_txt(path: Path, urls: Iterable[str]) -> Path:
    """Atomically write filtered URLs (one per line) to `path`."""
    path.parent.mkdir(parents=True, exist_ok=True)
    cleaned = filter_mapped_urls(list(urls))
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.stem}_", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fp:
            if cleaned:
                fp.write("\n".join(cleaned) + "\n")
        os.replace(tmp_path, path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
    return path


def compute_urls_sha256(urls: Iterable[str]) -> str:
    """Canonical order-independent SHA-256 hash of a filtered URL set."""
    canonical = sorted(set(filter_mapped_urls(list(urls))))
    return hashlib.sha256("\n".join(canonical).encode("utf-8")).hexdigest()


async def map_required_urls(
    domain: str = TARGET_DOMAIN,
    source: str = DEFAULT_SOURCE,
    max_urls: int = DEFAULT_MAX_URLS,
    concurrency: int = DEFAULT_CONCURRENCY,
    source_timeout: int = DEFAULT_SOURCE_TIMEOUT,
) -> list[str]:
    """Scan domain with Crawl4AI DomainMapper and return filtered URLs in memory."""
    config = DomainMapperConfig(
        source=source,
        max_urls=max_urls,
        concurrency=concurrency,
        extract_head=False,
        source_timeout=source_timeout,
    )
    async with DomainMapper() as mapper:
        results = await mapper.scan(domain, config=config)

    logger.info("Found %d total URLs | sources=%s", len(results), dict(Counter(r.get("source") for r in results)))

    filtered = filter_mapped_urls(results)
    section_counts = Counter(urlparse(u).path.strip("/").split("/")[0] for u in filtered)
    logger.info("Filtered to %d required URLs: %s", len(filtered), dict(section_counts))
    return filtered


def main() -> None:
    """CLI entry point to map and preview filtered Tata 1mg URLs."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Map and filter Tata 1mg URLs in memory.")
    parser.add_argument("--domain", default=TARGET_DOMAIN)
    parser.add_argument("--source", default=DEFAULT_SOURCE)
    parser.add_argument("--max-urls", type=int, default=DEFAULT_MAX_URLS)
    parser.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY)
    parser.add_argument("--source-timeout", type=int, default=DEFAULT_SOURCE_TIMEOUT)
    args = parser.parse_args()

    urls = asyncio.run(
        map_required_urls(
            domain=args.domain,
            source=args.source,
            max_urls=args.max_urls,
            concurrency=args.concurrency,
            source_timeout=args.source_timeout,
        )
    )
    logger.info("Sample URLs: %s", urls[:5])


if __name__ == "__main__":
    main()
