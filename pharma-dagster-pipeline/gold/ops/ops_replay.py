"""Operational CLI for Bronze-to-Gold v2 replay, auto-link metrics, and quarantine inspection."""

from __future__ import annotations

import argparse
import json
import os

from dotenv import load_dotenv
import psycopg

from gold.builders.build_tables_v2 import compute_gold_v2_quality_metrics, sync_gold_v2_from_silver
from silver.dlt.abdm_dlt import run_abdm_silver
from silver.dlt.hospital_loader import run_hospital_silver

load_dotenv()


def inspect_gold_v2(dsn: str) -> dict:
    with psycopg.connect(dsn) as conn:
        metrics = compute_gold_v2_quality_metrics(conn)
        with conn.cursor() as cur:
            cur.execute("SELECT version, applied_at FROM gold.schema_migrations ORDER BY version DESC LIMIT 5")
            migrations = [{"version": r[0], "applied_at": str(r[1])} for r in cur.fetchall()]
    return {"metrics": metrics, "recent_migrations": migrations}


def main() -> None:
    ap = argparse.ArgumentParser(description="Pharma Gold v2 operational replay & health inspection CLI.")
    ap.add_argument("--pg-dsn", default=os.getenv("DATABASE_URL"))
    sub = ap.add_subparsers(dest="cmd", required=True)

    sub.add_parser("status", help="Inspect Gold v2 migrations, presentation counts, auto_link_rate, and alerts.")
    sub.add_parser("replay-abdm-silver", help="Re-run ABDM Bronze -> Silver (dlt) idempotently.")

    hosp = sub.add_parser("replay-hospital-silver", help="Re-run Hospital Bronze -> Silver (dlt) for one tenant.")
    hosp.add_argument("--file-path", required=True)
    hosp.add_argument("--tenant-id", required=True)
    hosp.add_argument("--tenant-code", required=True)
    hosp.add_argument("--tenant-name", required=True)

    sub.add_parser("replay-gold-v2", help="Re-run Silver -> Gold v2 sync idempotently.")

    args = ap.parse_args()
    if not args.pg_dsn:
        raise SystemExit("DATABASE_URL or --pg-dsn is required.")

    if args.cmd == "status":
        print(json.dumps(inspect_gold_v2(args.pg_dsn), indent=2))
    elif args.cmd == "replay-abdm-silver":
        print(json.dumps(run_abdm_silver(pg_dsn=args.pg_dsn), indent=2, default=str))
    elif args.cmd == "replay-hospital-silver":
        print(
            json.dumps(
                run_hospital_silver(
                    file_path=args.file_path,
                    tenant_id=args.tenant_id,
                    tenant_code=args.tenant_code,
                    tenant_name=args.tenant_name,
                    pg_dsn=args.pg_dsn,
                ),
                indent=2,
                default=str,
            )
        )
    elif args.cmd == "replay-gold-v2":
        print(json.dumps(sync_gold_v2_from_silver(dsn=args.pg_dsn), indent=2, default=str))


if __name__ == "__main__":
    main()
