"""Bookkeeping for one pipeline cycle: map -> crawl -> upload -> partitions.

Plain Python (no Dagster, no network) so it can be tested alone and used by assets and sensors alike.

The cycle record is one small JSON file, output/cycle_state.json:
    cycle_id, status (running | finished), started_at, updated_at, finished_at
    data_file        the dated file THIS cycle crawls into, e.g. output/1mg_data_20261218_153000.json
    pending_files    crawled files that are not yet fully pushed to R2 / Postgres / partitions
    full_refresh     True when this cycle re-crawls URLs that were already crawled
    stages           what each step reported (counts, warnings)
    last_finished_at / last_full_refresh_at   survive into the next cycle (the trigger reads them)

The crawler's own progress file (output/crawl_state.sqlite, table crawl_status) decides which URLs are new:
a URL is done when its status is 'ok'. The helpers below only read or prepare that file.
"""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

CYCLE_FILE_NAME = "cycle_state.json"
STATE_DB_NAME = "crawl_state.sqlite"


def output_dir() -> Path:
    return Path(os.getenv("PHARMA_OUTPUT_DIR", "output"))


def cycle_path(out: Path | None = None) -> Path:
    return (out or output_dir()) / CYCLE_FILE_NAME


def state_db_path(out: Path | None = None) -> Path:
    return (out or output_dir()) / STATE_DB_NAME


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.isoformat()


def parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


# ----------------------------------------------------------------------------------------------------------------------
# The cycle record
# ----------------------------------------------------------------------------------------------------------------------

def load_cycle(out: Path | None = None) -> dict[str, Any] | None:
    path = cycle_path(out)
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None  # a damaged record is treated as "no record": the next cycle starts clean


def save_cycle(state: dict[str, Any], out: Path | None = None) -> None:
    path = cycle_path(out)
    path.parent.mkdir(parents=True, exist_ok=True)
    state["updated_at"] = _iso(_now())
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=".cycle_", suffix=".tmp")
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fp:
            json.dump(state, fp, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _baseline_refresh_time(out: Path) -> str | None:
    """When the data that already exists was crawled: the crawler's progress file, else the newest data file."""
    db = state_db_path(out)
    source = db if db.is_file() else None
    if source is None:
        files = sorted(out.glob("1mg_data*.json"), key=lambda f: f.stat().st_mtime)
        source = files[-1] if files else None
    if source is None:
        return None
    return _iso(datetime.fromtimestamp(source.stat().st_mtime, tz=timezone.utc))


def start_cycle(full_refresh: bool = False, out: Path | None = None) -> dict[str, Any]:
    """Begin a new cycle. Files from an unfinished earlier cycle are carried over, so no crawled record is ever lost."""
    out = out or output_dir()
    previous = load_cycle(out) or {}
    now = _now()
    carried = [f for f in previous.get("pending_files", []) if Path(f).is_file()]
    prev_file = previous.get("data_file")
    if previous.get("status") == "running":
        prev_file = previous.get("date_file")
        if prev_file and prev_file not in carried and Path(prev_file).is_file() and Path(prev_file).stat().st_size > 16:
            carried.append(prev_file)
    last_full_refresh = previous.get("last_full_refresh_at") 
    if last_full_refresh is None :
        last_full_refresh = _baseline_refresh_time(out) or _iso(now)
    stamp = now.strftime("%Y%m%d_%H%M%S")
    data_file = str(out / f"1mg_data_{stamp}.json")
    n = 1
    while Path(data_file).exists() or data_file == previous.get("data_file"):  # never reuse a name: batches are keyed by it
        n += 1
        data_file = str(out / f"1mg_data_{stamp}_{n}.json")
    state = {
        "cycle_id": now.strftime("%Y%m%d%H%M%S"),
        "status": "running",
        "started_at": _iso(now),
        "finished_at": None,
        "data_file": data_file,
        "pending_files": carried,
        "full_refresh": bool(full_refresh),
        "stages": {},
        "last_finished_at": previous.get("last_finished_at"),
        "last_full_refresh_at": last_full_refresh,
    }
    save_cycle(state, out)
    return state


def ensure_cycle(out: Path | None = None) -> dict[str, Any]:
    """The running cycle, or a new one when a step is started on its own from the Dagster page."""
    state = load_cycle(out)
    if state and state.get("status") == "running":
        return state
    return start_cycle(out=out)


def set_stage(name: str, out: Path | None = None, **info: Any) -> dict[str, Any]:
    state = ensure_cycle(out)
    state.setdefault("stages", {})[name] = {**info, "at": _iso(_now())}
    save_cycle(state, out)
    return state


def add_pending_file(path: str | Path, out: Path | None = None) -> None:
    state = ensure_cycle(out)
    p = str(path)
    if p not in state["pending_files"]:
        state["pending_files"].append(p)
    save_cycle(state, out)


def pending_files(out: Path | None = None) -> list[str]:
    state = load_cycle(out) or {}
    return [f for f in state.get("pending_files", []) if Path(f).is_file()]


def finish_cycle(out: Path | None = None) -> dict[str, Any]:
    """All files of this cycle are in R2, Postgres and the partitions. Silver and Gold are started by their own sensors."""
    state = ensure_cycle(out)
    now = _iso(_now())
    state["status"] = "finished"
    state["finished_at"] = now
    state["last_finished_at"] = now
    state["pending_files"] = []
    crawl = state.get("stages", {}).get("crawl", {})
    if state.get("full_refresh") and crawl.get("complete"):
        state["last_full_refresh_at"] = now
    save_cycle(state, out)
    return state


# ----------------------------------------------------------------------------------------------------------------------
# The crawler's progress file (crawl_status table, one row per URL)
# ----------------------------------------------------------------------------------------------------------------------

def _connect_state(db: Path) -> sqlite3.Connection:
    db.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS crawl_status ("
        "url TEXT PRIMARY KEY, status TEXT NOT NULL, http_status INTEGER, updated_at REAL NOT NULL)"
    )
    conn.commit()
    return conn


def done_urls(db: Path) -> set[str]:
    if not db.is_file():
        return set()
    conn = _connect_state(db)
    try:
        return {r[0] for r in conn.execute("SELECT url FROM crawl_status WHERE status = 'ok'")}
    finally:
        conn.close()


def recently_dead_urls(db: Path, days: float) -> set[str]:
    """Pages that answered 'not found' (404/410) within the last `days` days: retrying them every cycle wastes hours."""
    if days <= 0 or not db.is_file():
        return set()
    conn = _connect_state(db)
    try:
        cutoff = time.time() - days * 86400
        rows = conn.execute("SELECT url FROM crawl_status WHERE status = 'not_found' AND updated_at >= ?", (cutoff,))
        return {r[0] for r in rows}
    finally:
        conn.close()


def count_new_urls(urls: Iterable[str], db: Path, skip_dead_days: float = 0) -> int:
    """URLs the crawler still has to fetch: not done, and (optionally) not recently dead."""
    skip = done_urls(db) | recently_dead_urls(db, skip_dead_days)
    return sum(1 for u in urls if u and u not in skip)


def mark_all_stale(db: Path) -> int:
    """Full refresh: every finished URL becomes pending again. A refresh that is stopped half-way simply continues next run."""
    conn = _connect_state(db)
    try:
        cur = conn.execute("UPDATE crawl_status SET status = 'stale' WHERE status = 'ok'")
        conn.commit()
        return cur.rowcount
    finally:
        conn.close()


def iter_source_urls(files: Iterable[Path]) -> Iterable[str]:
    """source_url of every record in one-record-per-line data files (the crawler's output layout)."""
    for path in files:
        with Path(path).open(encoding="utf-8-sig") as fp:
            for line in fp:
                line = line.strip().rstrip(",").strip()
                if not line.startswith("{"):
                    continue
                try:
                    url = json.loads(line).get("source_url")
                except json.JSONDecodeError:
                    continue
                if url:
                    yield str(url)


def seed_state_from_urls(db: Path, urls: Iterable[str]) -> int:
    conn = _connect_state(db)
    n = 0
    try:
        now = _now().timestamp()
        batch: list[tuple[str, str, int, float]] = []
        for url in urls:
            if not url:
                continue
            batch.append((str(url), "ok", 200, now))
            if len(batch) >= 5000:
                conn.executemany("INSERT OR IGNORE INTO crawl_status VALUES (?, ?, ?, ?)", batch)
                n += len(batch)
                batch = []
        if batch:
            conn.executemany("INSERT OR IGNORE INTO crawl_status VALUES (?, ?, ?, ?)", batch)
            n += len(batch)
        conn.commit()
    finally:
        conn.close()
    return n

def seed_state_from_files(db: Path, files: list[Path]) -> int:
    """If the progress file is missing, rebuild it from data files already crawled, so nothing is crawled twice."""
    conn = _connect_state(db)
    n = 0
    try:
        now = _now().timestamp()
        batch: list[tuple[str, str, int, float]] = []
        for url in iter_source_urls(files):
            batch.append((url, "ok", 200, now))
            if len(batch) >= 5000:
                conn.executemany("INSERT OR IGNORE INTO crawl_status VALUES (?, ?, ?, ?)", batch)
                n += len(batch)
                batch = []
        if batch:
            conn.executemany("INSERT OR IGNORE INTO crawl_status VALUES (?, ?, ?, ?)", batch)
            n += len(batch)
        conn.commit()
    finally:
        conn.close()
    return n


def ensure_state_db(out: Path | None = None) -> tuple[Path, int]:
    """Return (path of the progress file, URLs seeded). Seeds only when the file does not exist yet."""
    out = out or output_dir()
    db = state_db_path(out)
    if db.is_file():
        return db, 0
    existing = sorted(out.glob("1mg_data*.json"))
    seeded = seed_state_from_files(db, existing) if existing else 0
    if not db.is_file():
        _connect_state(db).close()
    return db, seeded


# ----------------------------------------------------------------------------------------------------------------------
# Data files
# ----------------------------------------------------------------------------------------------------------------------

def repair_json_array(path: Path) -> bool:
    """Close a data file whose writer was killed mid-way (no final ']' and maybe a half-written last record).

    The crawler writes one record per line, so only the LAST line can be incomplete. If it is not valid JSON it is
    dropped; everything before it is kept. Returns True if the file had to be repaired.
    """
    path = Path(path)
    if not path.is_file() or path.stat().st_size == 0:
        return False
    size = path.stat().st_size
    with path.open("rb") as fp:
        fp.seek(max(0, size - 64))
        if fp.read().rstrip().endswith(b"]"):
            return False

    window = min(size, 8 * 1024 * 1024)
    with path.open("rb+") as fp:
        fp.seek(size - window)
        data = fp.read()
        nl = data.rfind(b"\n")
        if nl == -1 and window < size:
            raise ValueError(f"{path}: last record is larger than {window} bytes; cannot repair automatically")
        last_line = data[nl + 1 :]
        last_start = size - len(last_line)
        cut = size
        stripped = last_line.strip()
        if stripped and stripped != b"[":
            try:
                json.loads(stripped)
            except json.JSONDecodeError:
                cut = last_start  # half-written record: drop it
        elif stripped == b"[":
            cut = size
        # remove the separator (",", spaces, newlines) left at the end, but never the opening "["
        fp.truncate(cut)
        back = min(cut, 64)
        fp.seek(cut - back)
        chunk = fp.read(back)
        trimmed = chunk.rstrip(b", \r\n\t")
        fp.truncate(cut - (len(chunk) - len(trimmed)))
        fp.seek(0, 2)
        fp.write(b"\n]\n")
    return True