"""Integration tests verifying Dagster Definitions, jobs, sensors, and schedules."""

from __future__ import annotations

from dagster import Definitions

from pharma_pipeline import defs


def test_dagster_definitions_are_loadable():
    Definitions.validate_loadable(defs)


def test_expected_jobs_sensors_and_schedules_registered():
    repo = defs.get_repository_def()

    job_names = {j.name for j in repo.get_all_jobs()}
    for expected in (
        "bronze_map_job",
        "bronze_job",
        "bronze_cycle_job",
        "bronze_upload_job",
        "silver_job",
        "gold_job",
    ):
        assert expected in job_names

    sensor_names = {s.name for s in repo.sensor_defs}
    for expected in (
        "bronze_automation_sensor",
        "bronze_cycle_sensor",
        "r2_shards_sensor",
        "gold_automation_sensor",
    ):
        assert expected in sensor_names

    schedule_names = {s.name for s in repo.schedule_defs}
    assert "bronze_crawl_schedule" in schedule_names
