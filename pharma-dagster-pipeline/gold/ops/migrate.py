"""Versioned SQL schema migration runner for persistent Gold PostgreSQL tables."""

from __future__ import annotations

import argparse
import hashlib
import logging
import os
import re
from pathlib import Path
from typing import Any

import psycopg
from dotenv import load_dotenv
from psycopg import sql

load_dotenv()
logger = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"
V2_MIGRATIONS_DIR = MIGRATIONS_DIR / "v2"


def list_migration_files(
    migrations_dir: Path = MIGRATIONS_DIR,
    *,
    version: str = "v1",
) -> list[Path]:
    """Return sorted versioned *.sql migration files for 'v1', 'v2', or 'all'."""
    if version == "v1":
        if not migrations_dir.exists():
            return []
        return sorted(p for p in migrations_dir.iterdir() if p.is_file() and p.suffix == ".sql")
    if version == "v2":
        v2_dir = migrations_dir / "v2" if migrations_dir == MIGRATIONS_DIR else migrations_dir
        if not v2_dir.exists():
            return []
        return sorted(p for p in v2_dir.iterdir() if p.is_file() and p.suffix == ".sql")
    if version == "all":
        v1 = list_migration_files(migrations_dir, version="v1")
        v2 = list_migration_files(migrations_dir, version="v2")
        return sorted(v1 + v2, key=lambda p: p.name)
    raise ValueError(f"Unsupported migration version selector: {version!r}; expected 'v1', 'v2', or 'all'.")


def render_migration_sql(raw_sql: str, gold_schema: str) -> str:
    """Adapt migration SQL identifiers when targeting a non-default schema (e.g. tests)."""
    if gold_schema == "gold":
        return raw_sql
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", gold_schema):
        raise ValueError(f"Invalid PostgreSQL schema identifier: {gold_schema!r}")
    rendered = re.sub(r"\bCREATE SCHEMA IF NOT EXISTS gold\b", f"CREATE SCHEMA IF NOT EXISTS {gold_schema}", raw_sql)
    rendered = re.sub(r"schemaname\s*=\s*'gold'", f"schemaname = '{gold_schema}'", rendered)
    rendered = re.sub(r"\bgold\.", f"{gold_schema}.", rendered)
    return rendered


def apply_migrations(
    dsn: str,
    gold_schema: str = "gold",
    migrations_dir: Path = MIGRATIONS_DIR,
    *,
    version: str = "v1",
) -> dict[str, Any]:
    """Apply pending SQL schema migrations once and record them in schema_migrations."""
    files = list_migration_files(migrations_dir, version=version)
    if not files:
        return {"schema": gold_schema, "applied": [], "skipped": [], "total_files": 0}

    applied: list[str] = []
    skipped: list[str] = []

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {g}").format(g=sql.Identifier(gold_schema)))
            cur.execute(
                sql.SQL(
                    """
                    CREATE TABLE IF NOT EXISTS {g}.schema_migrations (
                        version TEXT PRIMARY KEY,
                        checksum TEXT NOT NULL,
                        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                    """
                ).format(g=sql.Identifier(gold_schema))
            )
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"gold_migrations_{gold_schema}",))

            cur.execute(
                sql.SQL("SELECT version, checksum FROM {g}.schema_migrations").format(
                    g=sql.Identifier(gold_schema)
                )
            )
            existing = {row[0]: row[1] for row in cur.fetchall()}

            for path in files:
                version = path.stem
                raw_sql = path.read_text(encoding="utf-8")
                checksum = hashlib.sha256(raw_sql.encode("utf-8")).hexdigest()

                if version in existing:
                    if existing[version] != checksum:
                        raise RuntimeError(
                            f"Gold migration '{version}' was modified after being applied "
                            f"(expected {existing[version]}, got {checksum}). "
                            "Add a new numbered migration file instead."
                        )
                    skipped.append(version)
                    continue

                rendered_sql = render_migration_sql(raw_sql, gold_schema)
                cur.execute(rendered_sql)
                cur.execute(
                    sql.SQL("INSERT INTO {g}.schema_migrations (version, checksum) VALUES (%s, %s)").format(
                        g=sql.Identifier(gold_schema)
                    ),
                    (version, checksum),
                )
                applied.append(version)

        conn.commit()

    return {
        "schema": gold_schema,
        "applied": applied,
        "skipped": skipped,
        "total_files": len(files),
    }


def main() -> None:
    """CLI entry point to apply Gold schema migrations."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Apply versioned SQL migrations for Gold PostgreSQL schema.")
    parser.add_argument("--pg-dsn", default=os.getenv("DATABASE_URL") or os.getenv("DESTINATION__POSTGRES__CREDENTIALS"))
    parser.add_argument("--gold-schema", default="gold")
    parser.add_argument("--version", choices=["v1", "v2", "all"], default="v1")
    args = parser.parse_args()

    if not args.pg_dsn:
        raise SystemExit("Missing Postgres DSN: set DATABASE_URL in .env or pass --pg-dsn.")

    res = apply_migrations(dsn=args.pg_dsn, gold_schema=args.gold_schema, version=args.version)
    logger.info("Gold migrations: %s", res)


if __name__ == "__main__":
    main()
