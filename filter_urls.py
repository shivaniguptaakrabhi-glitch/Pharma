"""Filter 1mg_urls.txt in-place to keep only /drugs/ and /generics/ URLs in UTF-8."""

from __future__ import annotations

import argparse
from pathlib import Path
from urllib.parse import urlparse


def decode_line(raw: bytes) -> str:
    """Decode a raw URL line cleanly to UTF-8 (falling back to cp1252)."""
    try:
        return raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        return raw.decode("cp1252", errors="replace").strip()


def filter_urls(input_path: Path, output_path: Path) -> dict[str, int]:
    """Keep /drugs/* and /generics/* URLs combined in one UTF-8 file."""
    kept: list[str] = []
    seen: set[str] = set()
    drugs = 0
    generics = 0
    dropped = 0

    with input_path.open("rb") as f:
        for raw in f:
            url = decode_line(raw)
            if not url or url in seen:
                continue
            seen.add(url)

            parsed = urlparse(url)
            if parsed.scheme not in ("http", "https") or parsed.query:
                dropped += 1
                continue

            segs = [s for s in parsed.path.split("/") if s]
            if len(segs) == 2 and segs[0] in ("drugs", "generics"):
                kept.append(url)
                if segs[0] == "drugs":
                    drugs += 1
                else:
                    generics += 1
            else:
                dropped += 1

    tmp_path = output_path.with_suffix(".tmp")
    tmp_path.write_text("\n".join(kept) + ("\n" if kept else ""), encoding="utf-8")
    tmp_path.replace(output_path)

    return {
        "drugs": drugs,
        "generics": generics,
        "kept_total": len(kept),
        "dropped": dropped,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Keep only /drugs/ and /generics/ URLs in 1mg_urls.txt.")
    parser.add_argument("--input", type=Path, default=Path("1mg_urls.txt"))
    parser.add_argument("--output", type=Path, default=Path("1mg_urls.txt"))
    args = parser.parse_args()

    stats = filter_urls(args.input, args.output)
    for k, v in stats.items():
        print(f"{k}: {v}")


if __name__ == "__main__":
    main()
