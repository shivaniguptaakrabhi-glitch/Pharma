"""Bounded TTL conversation session store & fixed-window rate limiter."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Callable


def _summarize_title(messages: list[dict[str, Any]]) -> str:
    for msg in messages:
        if msg.get("role") == "user":
            text = " ".join((msg.get("text") or "").split())
            if text:
                return text if len(text) <= 52 else text[:49].rstrip() + "..."
    return "Conversation"


class SessionStore:
    """Per-session chat history with optional SQLite persistence, TTL expiry, and turn trimming."""

    def __init__(
        self,
        *,
        ttl_sec: int = 3600,
        max_messages: int = 30,
        max_sessions: int = 15,
        db_path: str | Path | None = None,
        now_fn: Callable[[], float] | None = None,
    ) -> None:
        self._ttl_sec = ttl_sec
        self._max_messages = max_messages
        self._max_sessions = max(1, max_sessions)
        self._db_path = Path(db_path) if db_path else None
        self._now = now_fn or (time.time if self._db_path is not None else time.monotonic)
        self._lock = threading.Lock()
        self._sessions: dict[str, tuple[float, str, str, list[dict[str, Any]]]] = {}
        if self._db_path is not None:
            self._init_db()
            self._load_from_db()

    def _connect_db(self) -> sqlite3.Connection:
        assert self._db_path is not None
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        return sqlite3.connect(str(self._db_path), timeout=5.0)

    def _init_db(self) -> None:
        with self._connect_db() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS host_sessions (
                    session_id TEXT PRIMARY KEY,
                    owner_id TEXT NOT NULL DEFAULT 'default',
                    updated_epoch REAL NOT NULL,
                    updated_iso TEXT NOT NULL,
                    messages_json TEXT NOT NULL
                )
                """
            )
            cols = {r[1] for r in conn.execute("PRAGMA table_info(host_sessions)").fetchall()}
            if "owner_id" not in cols:
                conn.execute("ALTER TABLE host_sessions ADD COLUMN owner_id TEXT NOT NULL DEFAULT 'default'")
            conn.commit()

    def _load_from_db(self) -> None:
        now = self._now()
        with self._connect_db() as conn:
            rows = conn.execute(
                "SELECT session_id, owner_id, updated_epoch, updated_iso, messages_json FROM host_sessions ORDER BY updated_epoch ASC"
            ).fetchall()
            expired_ids: list[str] = []
            for sid, owner_id, up_epoch, up_iso, raw_msgs in rows:
                if now - float(up_epoch) >= self._ttl_sec:
                    expired_ids.append(sid)
                    continue
                try:
                    msgs = json.loads(raw_msgs)
                    if isinstance(msgs, list):
                        self._sessions[sid] = (float(up_epoch), str(up_iso), str(owner_id or "default"), msgs)
                except ValueError:
                    expired_ids.append(sid)
            if expired_ids:
                conn.executemany("DELETE FROM host_sessions WHERE session_id = ?", [(x,) for x in expired_ids])
                conn.commit()
            while len(self._sessions) > self._max_sessions:
                oldest_sid = next(iter(self._sessions))
                del self._sessions[oldest_sid]
                conn.execute("DELETE FROM host_sessions WHERE session_id = ?", (oldest_sid,))
            conn.commit()

    def _prune_expired(self, now: float) -> None:
        expired = [sid for sid, (updated_at, _, _, _) in self._sessions.items() if now - updated_at >= self._ttl_sec]
        for sid in expired:
            del self._sessions[sid]
        if expired and self._db_path is not None:
            with self._connect_db() as conn:
                conn.executemany("DELETE FROM host_sessions WHERE session_id = ?", [(x,) for x in expired])
                conn.commit()

    def get_history(self, session_id: str, *, owner_id: str | None = None) -> list[dict[str, Any]]:
        now = self._now()
        with self._lock:
            self._prune_expired(now)
            entry = self._sessions.get(session_id)
            if not entry:
                return []
            if owner_id is not None and entry[2] != owner_id:
                return []
            return [dict(m) for m in entry[3]]

    def append_turn(
        self,
        session_id: str,
        user_text: str,
        model_text: str,
        *,
        tool_calls: list[dict[str, Any]] | None = None,
        owner_id: str = "default",
    ) -> None:
        now = self._now()
        ts_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        with self._lock:
            self._prune_expired(now)
            prev = self._sessions.get(session_id)
            if prev is not None and prev[2] != owner_id:
                raise PermissionError("Session belongs to a different caller.")
            self._sessions.pop(session_id, None)
            existing = list(prev[3]) if prev is not None else []
            existing.append({"role": "user", "text": user_text})
            model_msg: dict[str, Any] = {"role": "model", "text": model_text}
            if tool_calls:
                model_msg["tool_calls"] = list(tool_calls)
            existing.append(model_msg)
            trimmed = _trim_preserving_turn_boundaries(existing, self._max_messages)
            saved = [dict(m) for m in trimmed]
            self._sessions[session_id] = (now, ts_iso, owner_id, saved)
            evicted: list[str] = []
            while len(self._sessions) > self._max_sessions:
                oldest_sid = next(iter(self._sessions))
                del self._sessions[oldest_sid]
                evicted.append(oldest_sid)

            if self._db_path is not None:
                with self._connect_db() as conn:
                    conn.execute(
                        """
                        INSERT INTO host_sessions (session_id, owner_id, updated_epoch, updated_iso, messages_json)
                        VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(session_id) DO UPDATE SET
                            owner_id = excluded.owner_id,
                            updated_epoch = excluded.updated_epoch,
                            updated_iso = excluded.updated_iso,
                            messages_json = excluded.messages_json
                        """,
                        (session_id, owner_id, float(now), ts_iso, json.dumps(saved, ensure_ascii=False)),
                    )
                    if evicted:
                        conn.executemany("DELETE FROM host_sessions WHERE session_id = ?", [(x,) for x in evicted])
                    conn.commit()

    def list_sessions(self, limit: int = 20, *, owner_id: str | None = None) -> list[dict[str, Any]]:
        now = self._now()
        with self._lock:
            self._prune_expired(now)
            items: list[dict[str, Any]] = []
            for sid, (_, ts_iso, entry_owner, msgs) in reversed(list(self._sessions.items())):
                if owner_id is not None and entry_owner != owner_id:
                    continue
                items.append(
                    {
                        "session_id": sid,
                        "title": _summarize_title(msgs),
                        "message_count": len(msgs),
                        "updated_at": ts_iso,
                    }
                )
                if len(items) >= limit:
                    break
            return items

    def delete(self, session_id: str, *, owner_id: str | None = None) -> bool:
        with self._lock:
            entry = self._sessions.get(session_id)
            if entry is None:
                return False
            if owner_id is not None and entry[2] != owner_id:
                return False
            del self._sessions[session_id]
            if self._db_path is not None:
                with self._connect_db() as conn:
                    conn.execute("DELETE FROM host_sessions WHERE session_id = ?", (session_id,))
                    conn.commit()
            return True

    def count(self) -> int:
        now = self._now()
        with self._lock:
            self._prune_expired(now)
            return len(self._sessions)


def _trim_preserving_turn_boundaries(
    messages: list[dict[str, str]], max_messages: int
) -> list[dict[str, str]]:
    if len(messages) <= max_messages:
        return list(messages)
    start = len(messages) - max_messages
    while start < len(messages) and messages[start].get("role") != "user":
        start += 1
    return list(messages[start:])


class FixedWindowRateLimiter:
    """Thread-safe per-caller HTTP API rate limiter."""

    def __init__(
        self,
        max_requests: int,
        window_ms: int,
        now_ms_fn: Callable[[], int] | None = None,
    ) -> None:
        self.max_requests = max_requests
        self.window_ms = window_ms
        self._now_ms = now_ms_fn or (lambda: int(time.monotonic() * 1000))
        self._lock = threading.Lock()
        self._buckets: dict[str, tuple[int, int]] = {}

    def allow(self, key: str) -> tuple[bool, int]:
        if self.max_requests <= 0:
            return True, 0
        now = self._now_ms()
        with self._lock:
            entry = self._buckets.get(key)
            if entry is None or now >= entry[1]:
                self._buckets[key] = (1, now + self.window_ms)
                return True, 0
            count, reset_at = entry
            if count >= self.max_requests:
                return False, max(1, reset_at - now)
            self._buckets[key] = (count + 1, reset_at)
            return True, 0
