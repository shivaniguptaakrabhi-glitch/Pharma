"""Gold-stage Dagster assets and blocking integrity checks across 10 normalized tables."""

import logging
from typing import Any

from dagster import (
    AllPartitionMapping,
    AssetCheckResult,
    AssetDep,
    AutomationCondition,
    AssetExecutionContext,
    Backoff,
    Config,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    asset,
    asset_check,
)

from gold.builders.build_tables import (
    check_gold_child_integrity,
    check_gold_integrity,
    ensure_api_readonly_role,
    sync_gold_child_tables,
    sync_gold_medicines,
)
from gold.builders.build_tables_v2 import compute_gold_v2_quality_metrics, sync_gold_v2_from_silver
from pharma_pipeline.assets.abdm import silver_abdm_tables
from pharma_pipeline.assets.hospital import silver_hospital_tables
from pharma_pipeline.assets.silver import silver_postgres_medicines
from pharma_pipeline.constants import POSTGRES_POOL
from pharma_pipeline.resources import PostgresResource

logger = logging.getLogger(__name__)

# Run Gold when Silver has changed AND every Silver shard has been loaded at least once AND none is queued/running
# (all built into eager()), AND no Silver shard is currently in a failed state. Without the last clause eager() would
# publish a mix of new and old shards while one shard is failing.
GOLD_AUTOMATION = AutomationCondition.eager() & ~AutomationCondition.any_deps_match(
    AutomationCondition.execution_failed()
)


class GoldSyncConfig(Config):
    """Explicit completeness gate preventing accidental deletion on partial Silver runs."""

    confirm_silver_complete: bool = False
    min_silver_rows: int = 1


@asset(
    group_name="gold",
    deps=[AssetDep(silver_postgres_medicines, partition_mapping=AllPartitionMapping())],
    automation_condition=GOLD_AUTOMATION,
    retry_policy=RetryPolicy(max_retries=2, delay=15, backoff=Backoff.EXPONENTIAL),
    pool=POSTGRES_POOL,
)
def gold_medicines(
    context: AssetExecutionContext,
    config: GoldSyncConfig,
    postgres: PostgresResource,
) -> dict[str, Any]:
    """Incrementally sync gold.medicines from Silver and enforce read-only API role."""
    result = sync_gold_medicines(
        dsn=postgres.dsn,
        silver_schema=postgres.silver_schema,
        gold_schema=postgres.gold_schema,
        confirm_silver_complete=config.confirm_silver_complete,
        min_silver_rows=config.min_silver_rows,
    )
    if postgres.ensure_api_role:
        ensure_api_readonly_role(
            dsn=postgres.dsn,
            role_name=postgres.api_role_name,
            password=postgres.resolved_api_role_password(),
            gold_schema=postgres.gold_schema,
            silver_schema=postgres.silver_schema,
        )
    context.add_output_metadata(
        {
            "gold_medicines_count": result["row_count"],
            "silver_count": result["silver_count"],
            "inserted": result["inserted"],
            "updated": result["updated"],
            "unchanged": result["unchanged"],
            "deleted": result["deleted"],
            "confirm_silver_complete": result["confirm_silver_complete"],
            "migrations_applied": MetadataValue.json(result["migrations_applied"]),
            "schema": MetadataValue.text(result["schema"]),
        }
    )
    logger.info(
        "Gold medicines synced (%s): inserted=%s updated=%s deleted=%s total=%s",
        result["schema"],
        result["inserted"],
        result["updated"],
        result["deleted"],
        result["row_count"],
    )
    return result


@asset(
    group_name="gold",
    deps=[gold_medicines],
    automation_condition=AutomationCondition.eager() & AutomationCondition.all_deps_blocking_checks_passed(),
    retry_policy=RetryPolicy(max_retries=2, delay=15, backoff=Backoff.EXPONENTIAL),
    pool=POSTGRES_POOL,
)
def gold_child_tables(
    context: AssetExecutionContext,
    postgres: PostgresResource,
) -> dict[str, Any]:
    """Incrementally reconcile all 9 normalized Gold child tables in PostgreSQL."""
    result = sync_gold_child_tables(
        dsn=postgres.dsn,
        silver_schema=postgres.silver_schema,
        gold_schema=postgres.gold_schema,
    )
    context.add_output_metadata(
        {
            "schema": MetadataValue.text(result["schema"]),
            "child_table_counts": MetadataValue.json(
                {k: v["row_count"] for k, v in result["tables"].items()}
            ),
        }
    )
    logger.info("Gold child tables synced (%s)", result["schema"])
    return result


@asset_check(asset=gold_medicines, blocking=True)
def gold_quality_check(postgres: PostgresResource) -> AssetCheckResult:
    """Verify 10 normalized Gold business tables, Silver row counts, null rates, UUIDs, and price > 0."""
    report = check_gold_integrity(
        dsn=postgres.dsn,
        silver_schema=postgres.silver_schema,
        gold_schema=postgres.gold_schema,
    )
    return AssetCheckResult(
        passed=report["passed"],
        metadata={
            "business_table_count": report["business_table_count"],
            "silver_count": report["silver_count"],
            "gold_count": report["gold_count"],
            "distinct_medicine_ids": report["distinct_medicine_ids"],
            "bad_mrp_count": report["bad_mrp_count"],
            "bad_price_per_unit_count": report["bad_price_per_unit_count"],
            "missing_updated_at": report["missing_updated_at"],
            "null_rates": MetadataValue.json(report["null_rates"]),
            "violations": MetadataValue.json(report["violations"]),
        },
    )


@asset_check(asset=gold_child_tables, blocking=True)
def gold_child_quality_check(postgres: PostgresResource) -> AssetCheckResult:
    """Verify Gold list-table counts/order against Silver and safety topic uniqueness."""
    report = check_gold_child_integrity(
        dsn=postgres.dsn,
        silver_schema=postgres.silver_schema,
        gold_schema=postgres.gold_schema,
    )
    return AssetCheckResult(
        passed=report["passed"],
        metadata={
            "duplicate_safety_topics": report["duplicate_safety_topics"],
            "child_checks": MetadataValue.json(report["child_checks"]),
            "violations": MetadataValue.json(report["violations"]),
        },
    )


@asset(
    group_name="gold",
    deps=[gold_medicines, gold_child_tables, silver_abdm_tables, silver_hospital_tables],
    automation_condition=GOLD_AUTOMATION,
    retry_policy=RetryPolicy(max_retries=2, delay=15, backoff=Backoff.EXPONENTIAL),
    pool=POSTGRES_POOL,
    kinds={"python", "postgres"},
    description="Syncs Gold v2 canonical catalog, crosswalk, and tenant-isolated hospital formulary from Silver.",
)
def gold_v2_catalog(
    context: AssetExecutionContext,
    postgres: PostgresResource,
) -> MaterializeResult:
    result = sync_gold_v2_from_silver(dsn=postgres.dsn)
    context.log.info("Gold v2 catalog synced: %s", result)
    return MaterializeResult(
        metadata={
            "migrations_applied": MetadataValue.json(result["migrations_applied"]),
            "abdm_clinical_drugs_loaded": result["abdm_clinical_drugs_loaded"],
            "hospital_items_loaded": result["hospital_items_loaded"],
            "total_presentations": result["total_presentations"],
            "auto_link_rate": MetadataValue.float(result["auto_link_rate"]),
            "unreviewed_crosswalks": result["unreviewed_crosswalks"],
            "alerts": MetadataValue.json(result["alerts"]),
        }
    )


@asset_check(asset=gold_v2_catalog, blocking=False)
def gold_v2_quality_check(postgres: PostgresResource) -> AssetCheckResult:
    """Verify Gold v2 presentation counts, zero orphan crosswalks, and auto_link_rate."""
    import psycopg

    with psycopg.connect(postgres.dsn) as conn:
        report = compute_gold_v2_quality_metrics(conn)
    return AssetCheckResult(
        passed=report["passed"],
        metadata={
            "total_presentations": report["total_presentations"],
            "auto_link_rate": MetadataValue.float(report["auto_link_rate"]),
            "verified_1mg_crosswalks": report["verified_1mg_crosswalks"],
            "unreviewed_crosswalks": report["unreviewed_crosswalks"],
            "orphan_crosswalks": report["orphan_crosswalks"],
            "alerts": MetadataValue.json(report["alerts"]),
        },
    )
