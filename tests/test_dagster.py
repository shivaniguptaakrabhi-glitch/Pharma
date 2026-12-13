"""Dagster definition sanity tests: silver/gold only, shard partitions, blocking check, 2 jobs."""

from dagster import StaticPartitionsDefinition

from pharma_pipeline import defs
from pharma_pipeline.assets.gold import gold_child_tables, gold_medicines, gold_quality_check
from pharma_pipeline.assets.silver import SHARDS_PARTITIONS, silver_postgres_medicines, silver_quality_check


def test_dagster_defs_structure():
    graph = defs.resolve_asset_graph()
    asset_keys = {k.to_user_string() for k in graph.get_all_asset_keys()}
    assert asset_keys == {
        "silver_postgres_medicines",
        "gold_medicines",
        "gold_child_tables",
    }

    assert isinstance(SHARDS_PARTITIONS, StaticPartitionsDefinition)
    assert SHARDS_PARTITIONS.get_partition_keys() == [f"part_{i:02d}" for i in range(1, 11)]
    assert silver_postgres_medicines.partitions_def == SHARDS_PARTITIONS
    assert gold_medicines.partitions_def is None
    assert gold_child_tables.partitions_def is None

    # Blocking asset checks stop downstream execution on failure
    assert next(iter(silver_quality_check.check_specs)).blocking is True
    assert next(iter(gold_quality_check.check_specs)).blocking is True

    # Only 2 jobs, no schedules, no sensors
    silver_job = defs.resolve_job_def("silver_job")
    gold_job = defs.resolve_job_def("gold_job")
    assert silver_job.partitions_def == SHARDS_PARTITIONS
    assert gold_job.partitions_def is None
    assert len(defs.jobs) == 2
    assert not (defs.schedules or [])
    assert not (defs.sensors or [])
