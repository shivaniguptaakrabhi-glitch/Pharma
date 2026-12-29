"""PostgreSQL Silver-layer DB helpers: advisory locks, chunked hash/image lookups, merge counts, pruning."""

from __future__ import annotations

import hashlib
import os
import sys
from typing import Any

import psycopg
from psycopg import sql

from silver.dlt.schema_hints import SilverLockError


def configure_dlt_postgres_env(pg_dsn: str | None = None) -> str | None:
    """Ensure dlt sees Postgres credentials from --pg-dsn or DATABASE_URL."""
    dsn = pg_dsn or os.getenv("DESTINATION__POSTGRES__CREDENTIALS") or os.getenv("DATABASE_URL")
    if dsn:
        os.environ["DESTINATION__POSTGRES__CREDENTIALS"] = dsn
    return dsn


def _connect(dsn: str, **kwargs: Any) -> Any:
    """Open a psycopg connection (honoring monkeypatches on silver.dlt_loader.psycopg if present)."""
    loader = sys.modules.get("silver.dlt.dlt_loader")
    pg = getattr(loader, "psycopg", psycopg) if loader is not None else psycopg
    return pg.connect(dsn, **kwargs)


class _SilverDb:
    """Manages session advisory locking and quarantine cleanup for a Silver Postgres schema."""

    def __init__(self, dsn: str, dataset_name: str) -> None:
        self.dsn = dsn
        self.dataset_name = dataset_name
        digest = hashlib.blake2b(f"tata_1mg_silver:{dataset_name}".encode("utf-8"), digest_size=8).digest()
        self._lock_key = int.from_bytes(digest, "big", signed=True)
        self._conn: psycopg.Connection | None = None
        self._locked = False

    def __enter__(self) -> "_SilverDb":
        self._ensure_conn()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _ensure_conn(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = _connect(self.dsn, autocommit=True)
        return self._conn

    def acquire_writer_lock(self) -> None:
        """Acquire session-level Postgres advisory writer lock or raise SilverLockError."""
        conn = self._ensure_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s::bigint)", (self._lock_key,))
            acquired = bool(cur.fetchone()[0])
        if not acquired:
            raise SilverLockError(
                f"Another Silver loader already holds the advisory writer lock for schema '{self.dataset_name}'."
            )
        self._locked = True

    def release_writer_lock(self) -> None:
        """Release the session advisory lock if held."""
        if self._locked and self._conn is not None and not self._conn.closed:
            try:
                with self._conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_unlock(%s::bigint)", (self._lock_key,))
            finally:
                self._locked = False

    def prune_stale_quarantine(
        self,
        *,
        source_key: str | None,
        current_quarantine_ids: list[str],
    ) -> int:
        """Delete stale quarantine rows for source_key not present in current_quarantine_ids."""
        if not source_key:
            return 0
        if not _table_has_column(self.dsn, self.dataset_name, "quarantine_medicines", "source_key"):
            return 0
        conn = self._ensure_conn()
        with conn.cursor() as cur:
            if current_quarantine_ids:
                cur.execute(
                    sql.SQL(
                        "DELETE FROM {}.quarantine_medicines "
                        "WHERE source_key = %s AND NOT (quarantine_id = ANY(%s))"
                    ).format(sql.Identifier(self.dataset_name)),
                    (source_key, current_quarantine_ids),
                )
            else:
                cur.execute(
                    sql.SQL("DELETE FROM {}.quarantine_medicines WHERE source_key = %s").format(
                        sql.Identifier(self.dataset_name)
                    ),
                    (source_key,),
                )
            return int(cur.rowcount or 0)

    def close(self) -> None:
        try:
            self.release_writer_lock()
        finally:
            if self._conn is not None and not self._conn.closed:
                self._conn.close()
            self._conn = None


def _table_has_column(dsn: str, dataset_name: str, table_name: str, column_name: str) -> bool:
    with _connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s AND column_name = %s
                """,
                (dataset_name, table_name, column_name),
            )
            return cur.fetchone() is not None


def _get_postgres_row_count(dsn: str, dataset_name: str) -> int:
    """Return current row count of `<dataset_name>.medicines` (0 if table does not exist yet)."""
    with _connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                FROM information_schema.tables
                WHERE table_schema = %s AND table_name = 'medicines'
                """,
                (dataset_name,),
            )
            if not cur.fetchone():
                return 0
            cur.execute(
                sql.SQL("SELECT COUNT(*) FROM {}.medicines").format(sql.Identifier(dataset_name))
            )
            return int(cur.fetchone()[0])


def fetch_chunk_hashes(
    dsn: str,
    dataset_name: str,
    medicine_ids: list[str],
) -> dict[str, str]:
    """Fetch existing content_hash for a bounded chunk of medicine_ids (zero full-table scan)."""
    if not medicine_ids:
        return {}
    if not _table_has_column(dsn, dataset_name, "medicines", "content_hash"):
        return {}
    with _connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL(
                    "SELECT medicine_id, content_hash FROM {}.medicines WHERE medicine_id = ANY(%s)"
                ).format(sql.Identifier(dataset_name)),
                (medicine_ids,),
            )
            return {row[0]: (row[1] or "") for row in cur.fetchall()}


def fetch_chunk_image_state(
    dsn: str,
    dataset_name: str,
    medicine_ids: list[str],
) -> dict[str, tuple[str | None, str | None]]:
    """Fetch existing (image_s3_key, image_storage_url) so non-verifying runs never overwrite with NULL."""
    if not medicine_ids or not _table_has_column(dsn, dataset_name, "medicines", "image_s3_key"):
        return {}
    has_storage_url = _table_has_column(dsn, dataset_name, "medicines", "image_storage_url")
    url_sel = sql.SQL("image_storage_url") if has_storage_url else sql.SQL("NULL::TEXT")
    with _connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL(
                    "SELECT medicine_id, image_s3_key, {url_sel} FROM {schema}.medicines WHERE medicine_id = ANY(%s)"
                ).format(url_sel=url_sel, schema=sql.Identifier(dataset_name)),
                (medicine_ids,),
            )
            return {row[0]: (row[1], row[2]) for row in cur.fetchall() if row[1] or row[2]}


def _get_postgres_merge_counts(
    dsn: str,
    dataset_name: str,
    loads_ids: list[str],
    before_count: int,
) -> dict[str, int]:
    """Measure actual rows inserted, updated, and present in Postgres after dlt merge."""
    after_count = _get_postgres_row_count(dsn, dataset_name)
    inserted = max(0, after_count - before_count)
    written_by_load = 0
    if loads_ids and after_count > 0 and _table_has_column(dsn, dataset_name, "medicines", "_dlt_load_id"):
        with _connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql.SQL("SELECT COUNT(*) FROM {}.medicines WHERE _dlt_load_id = ANY(%s)").format(
                        sql.Identifier(dataset_name)
                    ),
                    (loads_ids,),
                )
                written_by_load = int(cur.fetchone()[0])
    updated = max(0, written_by_load - inserted)
    return {
        "postgres_total_rows": after_count,
        "postgres_rows_written": written_by_load,
        "inserted": inserted,
        "updated": updated,
    }
