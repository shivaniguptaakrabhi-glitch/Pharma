"""Schema coverage reporter for Silver tables against schema/medicine_schema.yaml."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

import psycopg
import yaml
from dotenv import load_dotenv
from psycopg import sql

load_dotenv()

DEFAULT_SCHEMA_PATH = Path("schema/medicine_schema.yaml")

_TAG_ALIASES = {
    "M": "M",
    "[M]": "M",
    "MANDATORY": "M",
    "R": "R",
    "[R]": "R",
    "RECOMMENDED": "R",
    "O": "O",
    "[O]": "O",
    "OPTIONAL": "O",
}


def _to_snake_case(name: str) -> str:
    s = re.sub(r"([A-Z]+)", r"_\1", name).lstrip("_").lower()
    return re.sub(r"__+", "_", s)


def _normalize_tag(raw_tag: Any) -> str:
    key = str(raw_tag or "").strip().upper()
    return _TAG_ALIASES.get(key, key.strip("[]") or "O")


def load_schema_fields(schema_path: Path = DEFAULT_SCHEMA_PATH) -> list[dict[str, str]]:
    """Load schema field specifications with tag (M/R/O) and source (scraped/external/workflow)."""
    data = yaml.safe_load(Path(schema_path).read_text(encoding="utf-8")) or {}
    fields: list[dict[str, str]] = []

    def _add_entry(section: str, item: Any) -> None:
        if isinstance(item, dict):
            name = str(item["name"]).strip()
            tag = _normalize_tag(item.get("tag", "O"))
            source = str(item.get("source", "scraped")).strip().lower()
            if source not in {"scraped", "external", "workflow"}:
                raise ValueError(f"Unsupported source {source!r} for field {name!r}")
            entry = {
                "section": section,
                "name": name,
                "tag": tag,
                "source": source,
                "silver_column": str(item.get("silver_column") or _to_snake_case(name)),
            }
            if item.get("child_table"):
                entry["child_table"] = str(item["child_table"])
            if item.get("child_column"):
                entry["child_column"] = str(item["child_column"])
            fields.append(entry)
        elif isinstance(item, str):
            m = re.match(r"^\s*\[?([MRO])\]?\s+([A-Za-z0-9_]+)\s*$", item)
            if m:
                tag, name = m.group(1), m.group(2)
                fields.append(
                    {
                        "section": section,
                        "name": name,
                        "tag": tag,
                        "source": "scraped",
                        "silver_column": _to_snake_case(name),
                    }
                )

    if isinstance(data, dict) and isinstance(data.get("sections"), dict):
        for sec, items in data["sections"].items():
            for item in items or []:
                _add_entry(str(sec), item)
    elif isinstance(data, dict) and isinstance(data.get("fields"), list):
        for item in data["fields"]:
            _add_entry(str(item.get("section", "DEFAULT") if isinstance(item, dict) else "DEFAULT"), item)
    elif isinstance(data, list):
        for item in data:
            _add_entry("DEFAULT", item)

    return fields


def _fetch_schema_columns(cur, schema_name: str) -> dict[str, dict[str, str]]:
    """Return {table_name: {column_name: data_type}} for a Postgres schema."""
    cur.execute(
        """
        SELECT table_name, column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = %s
        ORDER BY table_name, ordinal_position
        """,
        (schema_name,),
    )
    tables: dict[str, dict[str, str]] = {}
    for tbl, col, dtype in cur.fetchall():
        tables.setdefault(tbl, {})[col] = str(dtype).lower()
    return tables


def _non_empty_predicate(col_ident: sql.Identifier, dtype: str, alias: str = "m") -> sql.Composable:
    ref = sql.SQL("{a}.{c}").format(a=sql.Identifier(alias), c=col_ident)
    if "json" in dtype:
        return sql.SQL("{r} IS NOT NULL AND {r} <> 'null'::jsonb AND {r} <> '{{}}'::jsonb AND {r} <> '[]'::jsonb").format(r=ref)
    if dtype in {"text", "character varying", "character", "varchar"}:
        return sql.SQL("{r} IS NOT NULL AND btrim({r}) <> ''").format(r=ref)
    return sql.SQL("{r} IS NOT NULL").format(r=ref)


def compute_silver_coverage(
    dsn: str,
    silver_schema: str = "pharma",
    schema_path: Path = DEFAULT_SCHEMA_PATH,
    min_scraped_mandatory_rate: float = 0.0001,
) -> dict[str, Any]:
    """Compute Silver fill rates for every schema field grouped by tag (M/R/O)."""
    spec_fields = load_schema_fields(schema_path)
    results: list[dict[str, Any]] = []
    failures: list[str] = []

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            tables = _fetch_schema_columns(cur, silver_schema)
            med_cols = tables.get("medicines", {})
            if not med_cols:
                raise RuntimeError(f"Silver table {silver_schema}.medicines not found or has no columns.")

            cur.execute(sql.SQL("SELECT COUNT(*) FROM {s}.medicines").format(s=sql.Identifier(silver_schema)))
            total_rows = int(cur.fetchone()[0])

            for spec in spec_fields:
                filled = 0
                child_table = spec.get("child_table")
                child_column = spec.get("child_column")
                silver_col = spec["silver_column"]

                if child_table and child_table in tables and total_rows > 0:
                    ct_cols = tables[child_table]
                    if "_dlt_parent_id" in ct_cols:
                        if child_column and child_column in ct_cols:
                            pred = _non_empty_predicate(sql.Identifier(child_column), ct_cols[child_column], alias="c")
                        else:
                            pred = sql.SQL("TRUE")
                        cur.execute(
                            sql.SQL(
                                """
                                SELECT COUNT(DISTINCT m.medicine_id)
                                FROM {s}.medicines m
                                JOIN {s}.{ct} c ON c._dlt_parent_id = m._dlt_id
                                WHERE {pred}
                                """
                            ).format(
                                s=sql.Identifier(silver_schema),
                                ct=sql.Identifier(child_table),
                                pred=pred,
                            )
                        )
                        filled = int(cur.fetchone()[0])
                elif silver_col in med_cols and total_rows > 0:
                    pred = _non_empty_predicate(sql.Identifier(silver_col), med_cols[silver_col], alias="m")
                    cur.execute(
                        sql.SQL("SELECT COUNT(*) FROM {s}.medicines m WHERE {pred}").format(
                            s=sql.Identifier(silver_schema),
                            pred=pred,
                        )
                    )
                    filled = int(cur.fetchone()[0])
                elif total_rows > 0:
                    # Fallback: handle dlt-flattened nested dict columns like prefix__status / prefix__description
                    flat_cols = [(c, dt) for c, dt in med_cols.items() if c.startswith(f"{silver_col}__")]
                    if flat_cols:
                        preds = sql.SQL(" OR ").join(
                            _non_empty_predicate(sql.Identifier(c), dt, alias="m") for c, dt in flat_cols
                        )
                        cur.execute(
                            sql.SQL("SELECT COUNT(*) FROM {s}.medicines m WHERE ({preds})").format(
                                s=sql.Identifier(silver_schema),
                                preds=preds,
                            )
                        )
                        filled = int(cur.fetchone()[0])

                fill_rate = (filled / total_rows) if total_rows > 0 else 0.0
                failed = (
                    spec["tag"] == "M"
                    and spec["source"] == "scraped"
                    and (total_rows == 0 or fill_rate < min_scraped_mandatory_rate)
                )
                if failed:
                    failures.append(
                        f"[{spec['tag']}] {spec['name']} (source=scraped): {filled}/{total_rows} ({fill_rate:.1%})"
                    )

                results.append(
                    {
                        **spec,
                        "filled": filled,
                        "total": total_rows,
                        "fill_rate": round(fill_rate, 6),
                        "failed": failed,
                    }
                )

    by_tag: dict[str, list[dict[str, Any]]] = {"M": [], "R": [], "O": []}
    for row in results:
        by_tag.setdefault(row["tag"], []).append(row)

    return {
        "silver_schema": silver_schema,
        "total_medicines": total_rows,
        "passed": len(failures) == 0,
        "failures": failures,
        "fields": results,
        "by_tag": by_tag,
    }


def format_coverage_report(report: dict[str, Any]) -> str:
    """Format coverage metrics grouped by [M], [R], [O] tags."""
    lines = [
        f"Silver Schema Coverage Report ({report['silver_schema']}.medicines: {report['total_medicines']} medicines)",
        "=" * 78,
    ]
    labels = {"M": "[M] Mandatory", "R": "[R] Recommended", "O": "[O] Optional"}
    for tag in ("M", "R", "O"):
        rows = report["by_tag"].get(tag, [])
        if not rows:
            continue
        lines.append(f"\n{labels.get(tag, tag)} ({len(rows)} fields)")
        lines.append("-" * 78)
        for r in rows:
            status = "FAIL" if r["failed"] else ("OK" if r["source"] == "scraped" else f"SKIP ({r['source']})")
            lines.append(
                f"  [{r['tag']}] {r['name']:<32} {r['source']:<9} {r['filled']:>5}/{r['total']:<5} ({r['fill_rate']*100:5.1f}%)  {status}"
            )
    lines.append("\n" + ("PASSED" if report["passed"] else f"FAILED: {len(report['failures'])} scraped [M] fields unpopulated"))
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Report Silver field fill rates against schema/medicine_schema.yaml.")
    parser.add_argument("--pg-dsn", default=os.getenv("DATABASE_URL") or os.getenv("DESTINATION__POSTGRES__CREDENTIALS"))
    parser.add_argument("--silver-schema", default="pharma")
    parser.add_argument("--schema-path", type=Path, default=DEFAULT_SCHEMA_PATH)
    parser.add_argument("--min-scraped-m-fill", type=float, default=0.0001)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    if not args.pg_dsn:
        raise SystemExit("Missing Postgres DSN: set DATABASE_URL or pass --pg-dsn.")

    report = compute_silver_coverage(
        dsn=args.pg_dsn,
        silver_schema=args.silver_schema,
        schema_path=args.schema_path,
        min_scraped_mandatory_rate=args.min_scraped_m_fill,
    )
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print(format_coverage_report(report))

    if not report["passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
